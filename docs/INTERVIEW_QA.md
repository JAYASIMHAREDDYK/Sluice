# Sluice interview questions

## Rate limiting

### Why use a Redis token bucket instead of a fixed window?

- **Follow-ups** — How do capacity and refill rate affect bursts? Why call Redis TIME inside Lua?
- **Model answer** — I keep a bucket per tenant, with a default capacity of 100 and refill rate of 50 per second. The Lua script calculates the available tokens and spends a token atomically, so simultaneous gateway requests cannot both spend the last one. Redis TIME gives gateway instances a common clock, and the bucket refills as time passes instead of resetting at a window boundary. When there is too little credit, I return 429 with Retry-After based on the deficit, rounded up to at least one second.
- **Weak answer to avoid** — Redis automatically limits each tenant to 50 requests in every second.

## Idempotency

### Why store a SHA-256 hash alongside the response?

- **Follow-ups** — What if the JSON fields arrive in a different order? Why also keep a PostgreSQL unique constraint?
- **Model answer** — I hash the canonicalized payload after substituting the normalized request fields. Sorting object keys recursively lets a client reorder JSON properties and get the same digest, while array order still matters. The stored digest lets the gateway distinguish a replay from a different payload that reuses the key. I also enforce uniqueness in PostgreSQL so replayed Kafka messages cannot apply the same tenant and key to the balance twice.
- **Weak answer to avoid** — Hashing the key itself verifies that the client sent the same body.

## Redis lease

### Why reserve the key before publishing?

- **Follow-ups** — Why does the initial lease default to 30 seconds? When does it get the 24-hour TTL?
- **Model answer** — I reserve the tenant and key atomically to stop simultaneous requests from publishing independently while the lease is live. The default 30-second expiration gives a client a way to try again if the reserving process disappears. A matching duplicate still in flight gets 409 with Retry-After of 1. I write the completed response with a default 24-hour TTL after the Kafka acknowledgement, so completed replays can get the original 202 and transaction ID.
- **Weak answer to avoid** — Every matching duplicate immediately gets 202.

## Kafka producer

### Why use acks -1 and enable producer idempotence?

- **Follow-ups** — How does acks 1 differ? What durability does local Compose actually provide?
- **Model answer** — I request acknowledgements from the in-sync replicas before treating the send as successful. I enable producer idempotence to address broker duplicates caused by producer retries. A fresh application-level resend can still create another record, so PostgreSQL retains its own dedupe constraint. The local configuration has one broker and replication factor 1, so acks -1 adds no replica durability over acks 1 there.
- **Weak answer to avoid** — Acks -1 guarantees exactly-once processing even when the sole broker fails.

## Partitioning

### Why key Kafka messages by tenant and account?

- **Follow-ups** — Why encode each part before joining them? What happens to a hot account?
- **Model answer** — I use the encoded tenant and account joined by a colon so events for the same pair route together under the same partition layout. Encoding keeps a colon inside an identifier from being confused with the separator. Kafka provides ordering within a partition and unrelated accounts may share it. A hot account stays concentrated on its partition, and taking a record out of the main path through the DLQ breaks end-to-end FIFO for that account.
- **Weak answer to avoid** — Each account has its own Kafka partition.

## Consumer and offsets

### Why turn off automatic batch resolution?

- **Follow-ups** — How does resolving an offset differ from committing it? When can the first read start at the beginning?
- **Model answer** — I set eachBatchAutoResolve to false so I can resolve individual offsets after their handling path completes. On the valid path I await the database transaction before resolving its items, and on the DLQ path I await the send. The commit helper lets KafkaJS commit eligible progress under its offset policy. FROM_BEGINNING controls where a group without a usable committed offset starts, while an existing usable offset takes precedence.
- **Weak answer to avoid** — Calling resolveOffset immediately persists that offset to Kafka.

## PostgreSQL locking and transactions

### Why lock accounts in a consistent order and use ON CONFLICT?

- **Follow-ups** — How would optimistic locking change contention handling? Why claim the key in the same transaction as the balance update?
- **Model answer** — I sort account pairs by tenant and then account so batches that overlap request row locks in a consistent order. The SQL uses WITH ORDINALITY to preserve that order for SELECT FOR UPDATE. I use INSERT ON CONFLICT DO NOTHING and its returned keys to choose which records may change balances. I keep the claim, ledger insert and balance update inside one transaction, so rolling back a write also releases its claim. An optimistic design would need version checks and a conflict retry path that this code does not implement.
- **Weak answer to avoid** — The locks make all deadlocks impossible.

## DLQ and retries

### Why separate permanent failures from transient database failures?

- **Follow-ups** — What identifies an individual attempt? Where is the error text recorded?
- **Model answer** — I isolate records individually when a batch fails with a non-transient error so healthy records can still be saved. I count permanent isolated failures by topic, partition and offset, with a default limit of 5. Transient database failures take the delay-and-throw path without incrementing the count. A dead-letter record carries the payload, the error text and a failure timestamp, and the source offset is resolved after the send succeeds.
- **Weak answer to avoid** — Every exception uses one retry, including a database outage.

## Failure scenarios

### 1. What if the gateway crashes after reserving but before publishing?

- **Follow-ups** — What does a matching retry see while the key exists? What releases the reservation if the process never returns?
- **Model answer** — I leave an in-flight Redis hash with a default TTL of 30 seconds. While it exists, a matching retry that passes the rate limit receives 409 with Retry-After of 1. If no publish took place, nothing reaches the worker for that request. After expiry, the next eligible retry can reserve the key and publish.
- **Weak answer to avoid** — Kafka automatically resumes the HTTP request.

### 2. What if the completed Redis key expires after 24 hours?

- **Follow-ups** — Does the retry get the original ID? How does behavior differ if the worker has yet to persist the first event?
- **Model answer** — I treat the missing Redis key as a new reservation. The retry can publish another event and return 202 with a fresh ID. The database key is retained independently, so once a worker transaction claims it, later events for that tenant and key skip the balance effect. If the original event has not been persisted, whichever event successfully claims the key is the one the database accepts.
- **Weak answer to avoid** — The database gives the gateway the old cached 202.

### 3. What if PostgreSQL is down for 30 seconds?

- **Follow-ups** — What do clients see from POST and health? Does the outage spend the permanent-failure budget?
- **Model answer** — I can still accept and buffer transactions in Kafka if Redis and Kafka are healthy. The health endpoint reports degraded with HTTP 200 when PostgreSQL alone is unhealthy. When the worker recognizes a transient database error, it waits and throws without counting that error toward the DLQ threshold. Pending work can be retried after recovery, so ingestion and persistence can temporarily fall out of step.
- **Weak answer to avoid** — The gateway writes directly to PostgreSQL and returns 503 during every database outage.

### 4. What if two matching requests with the same key arrive together?

- **Follow-ups** — Can both get 202? Where is the race decided?
- **Model answer** — I let the Redis Lua check reserve a missing key atomically. A matching request that arrives during that lease receives 409 if it passes validation and rate limiting. If it arrives after completion, it receives the cached 202, so both requests can see 202 without both publishing. This behavior assumes the reservation survives the publish window.
- **Weak answer to avoid** — Both requests publish and Redis cleans up the extra message.

### 5. What if the same key is used with a different body?

- **Follow-ups** — Does the result depend on whether the first publish is still in flight? Does the worker compare hashes?
- **Model answer** — I compare the digest before considering the in-flight status. While the key exists, the changed digest returns 422 and that request does not publish. Field reordering alone is handled by canonicalization, while changing the amount changes the hashed payload. After Redis expires, PostgreSQL still deduplicates by tenant and key, and it does not compare the request hashes.
- **Weak answer to avoid** — A duplicate key always triggers 409.

### 6. What if the consumer crashes after COMMIT and before the offset commit?

- **Follow-ups** — What does Kafka replay? How is the balance protected?
- **Model answer** — I expect another consumer to be able to read the event again from the committed position. The PostgreSQL transaction has already saved the idempotency key alongside the ledger and balance effects. On replay, the key insert does nothing and yields no accepted transaction for that record. That makes the database effect repeat-safe while delivery remains at least once.
- **Weak answer to avoid** — PostgreSQL COMMIT advances the Kafka offset.

### 7. What if Kafka receives the event but the gateway gets a send error?

- **Follow-ups** — What does the client see? Can the next request create another Kafka record?
- **Model answer** — I handle the rejected send by attempting to delete the matching in-flight hash and replying 503. A failed response from the send path can leave the actual broker outcome uncertain. If cleanup succeeds, a later request can reserve the key and publish again. PostgreSQL's unique claim protects the balance if both records are delivered.
- **Weak answer to avoid** — A 503 proves Kafka never received the event.

### 8. What if Kafka acknowledges the send but marking Redis done fails?

- **Follow-ups** — Will the client receive 503? What can a retry get while the lease survives?
- **Model answer** — I log the markDone error and return 202 because Kafka has already acknowledged the event. If the write did not take effect and the lease is still present, a matching retry can get 409. If the key later expires, the retry can publish again. PostgreSQL still uses the tenant and key to prevent a duplicate balance effect.
- **Weak answer to avoid** — The gateway rolls back the acknowledged Kafka publish.

### 9. What if publishing to the DLQ itself fails?

- **Follow-ups** — When is the source offset resolved for that record? What may happen after an uncertain acknowledgement?
- **Model answer** — I await the DLQ send before resolving that record's source offset. A rejection throws out of that path before the record's resolution. The worker can see the input again, and the in-memory retry state depends on whether the process remains alive. An ambiguous send can result in repeated DLQ records because the send and source offset are separate operations.
- **Weak answer to avoid** — The source is committed first so a broken DLQ cannot block it.

### 10. What if a poison record follows a valid record in the same fetched batch?

- **Follow-ups** — When does the worker resolve the poison offset? What does KafkaJS do if the later database write throws?
- **Model answer** — I collect valid records for a later database write while immediately dead-lettering malformed records during the scan. The malformed record can therefore resolve an offset beyond a valid record whose database write has not finished. KafkaJS tracks resolved progress as a partition position and can commit it on handler error, so this mixed-batch ordering can skip that earlier valid record after a failure. The database dedupe only protects events that reach the database write path.
- **Weak answer to avoid** — The successful-path ordering proves every valid record always reaches PostgreSQL.

### 11. What if the original publish outlives the lease?

- **Follow-ups** — Can a newer request acquire the same key? Does cleanup verify a unique lease owner?
- **Model answer** — I use a TTL-based reservation, so a newer request can acquire the key while an older publish is still outstanding. A late markDone writes its digest and response without checking an ownership token. Cleanup checks the in-flight status and digest, so a newer reservation with the same digest can also match. The database key protects the balance but cannot ensure a single Kafka event or consistent HTTP replay IDs in that race.
- **Weak answer to avoid** — SHA-256 gives every reservation a unique owner.

## Testing

### What does the 10,000-request integration test establish?

- **Follow-ups** — Why increase the tenant limits in the test? Which replay cases does it assert?
- **Model answer** — I send 10,000 concurrent requests with one tenant and key and require every response to be 202 or 409. The high test bucket settings keep throttling from obscuring the idempotency assertions. I then verify that a reordered replay returns the original ID, a changed payload gives 422, and an invalid amount gives 400. The Kafka inspector and database assertions check one observed event, one ledger row, one key claim and the expected balance for that run.
- **Weak answer to avoid** — This one test proves the system can handle every production failure.

## Benchmarks

### How would you explain the difference between ingestion and write throughput?

- **Follow-ups** — What load did k6 generate? Do those figures describe the current build?
- **Model answer** — I report 2,565 requests per second at ingestion and about 625 transactions per second for the worker as the README's historical measurements. The run used a single machine and elevated limits, with 100 peak virtual users over 40 seconds. The HTTP path ends after queuing, whereas the worker executes database locking and writes. Kafka can buffer the difference as lag, and the README identifies these figures as pre-hardening measurements.
- **Weak answer to avoid** — The current worker sustains 2,565 committed transactions per second.

## Scaling

### What limits the benefit of adding workers?

- **Follow-ups** — What would you inspect for an uneven workload? What remains shared when adding gateways?
- **Model answer** — I put workers in a Kafka consumer group so they can divide partitions. The local topic has 3 partitions, and the same account key remains tied to one partition under the same layout. Database row locks can still serialize overlapping account updates, so adding processes alone does not remove hot-account contention. Additional gateways still share Redis bucket and lease state, and the metrics endpoint reports aggregate consumer lag from Kafka offsets.
- **Weak answer to avoid** — Adding another process always doubles throughput.
