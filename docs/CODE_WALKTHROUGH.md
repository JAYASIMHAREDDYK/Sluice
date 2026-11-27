# Sluice code walkthrough

Line ranges refer to the working tree used for this refactor, including its existing validation and operations-console routes. Blank lines and closing delimiters belong to adjacent blocks. Each entry moves from purpose to an example and then the consequence of a change or another design.

A successful POST acknowledges a Kafka send. PostgreSQL persistence happens later. The design uses at-least-once delivery and database deduplication, with no exactly-once claim. See the mixed-batch caveat in the worker section.

## gateway/main.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–15 | Imports the server, clients, application helpers and Node utilities. Module-relative paths let the gateway locate its UI from another working directory. | Current-directory paths would depend on launch location. A static-file plugin would add a dependency. |
| 17–22 | Allowlists UI paths and MIME types. Both the root and index URL serve HTML. | An omitted asset cannot load. A generic file route needs containment checks and MIME detection. |
| 24–39 | Loads environment options with local defaults. Broker lists allow comma separation and surrounding whitespace. | Removing normalization can hand invalid broker addresses to KafkaJS. A config library would add a dependency. |
| 41–46 | Falls back on invalid list limits and caps oversized requests. | Unbounded queries can return huge results. A 400 response for invalid limits would change the API. |
| 48–62 | Creates an injectable Fastify app and registers assets with MIME types and revalidation. Tests can invoke routes without a bound port. | Binding during construction would complicate tests. Long-lived asset caching would need versioned filenames. |
| 64–96 | Probes Redis, Kafka admin and PostgreSQL separately. Without admin, producer presence supplies the Kafka result. | A single combined check can obscure which service failed. Removing the fallback changes injected-app health results. |
| 98–103 | Maps ingestion dependency health to 200 or 503. A database-only failure reports degraded with 200. | Requiring PostgreSQL would change readiness during a buffered outage. Separate readiness endpoints would add a contract. |
| 105–111 | Validates and extracts POST input before touching Redis. A string amount gets 400. | Skipping validation lets invalid input reach the queue. A Fastify schema would still need custom header/body reconciliation. |
| 113–124 | Spends a tenant token before idempotency. An empty bucket yields 429 with Retry-After, and Redis failure yields 503. | Checking duplicates first changes which status wins and which requests spend tokens. Failing open bypasses throttling. |
| 126–134 | Overlays normalized fields for hashing and creates a candidate UUID and reply. Extra body fields contribute to the digest. | Hashing raw serialization is sensitive to field order. Hashing only event fields changes which payloads match. |
| 136–142 | Checks or reserves the key in Redis, returning 503 on lookup failure. | Publishing without a lease loses the concurrent-publish guard. Database-only uniqueness would still permit duplicate Kafka events and would not cache the HTTP reply. |
| 144–153 | Sends 422 for a mismatch, 409 with a retry hint for a live matching lease, or the cached 202 for a completed match. | Returning 202 for a live lease can imply success before acknowledgement. Waiting on the first request needs extra coordination and longer-lived connections. |
| 155–162 | Creates the event from validated fields plus a timestamp. Its UUID matches the candidate reply. | Copying the whole body broadens the event contract. Generating the ID in the worker leaves the gateway without it. |
| 164–175 | Awaits publishing and conditionally cleans up the lease on rejection. Even cleanup failure leaves a 503 response. | Leaving the lease forces retries to wait for expiry. Unconditional deletion could erase another body's reservation or a completed result. |
| 177–185 | Marks completion after acknowledgement. A Redis error here is logged and the client still gets 202. | Completing early can cache success for an unpublished event. A 503 after Kafka acknowledgement can prompt another send. |
| 187–218 | Reads account balances with optional parameterized filters, stable order, bounded results and text balances. Query failure returns 503. | Interpolating values loses parameter safety. Casting BIGINT to Number risks precision loss, and unbounded reads can consume more resources. |
| 220–251 | Lists ledger rows using the same filter policy, with newest timestamps first and amounts as text. | Omitting order loses recent-first behavior. Cursor pagination needs new parameters and a tie-breaker. |
| 253–276 | Runs database counts and sums concurrently and records errors separately. Empty sums become textual zero. | Serial queries add latency without supplying a shared snapshot. A consistent snapshot would require a different query or transaction plan. |
| 278–299 | Reads topic ends and committed positions, treating optional fetch failures as empty. A missing group position contributes zero progress. | Topic-end sums are positions and can differ from retained record counts. Actual counts need different instrumentation. |
| 301–317 | Formats the Kafka metrics, captures Kafka errors independently, sends metrics with 200, and returns the app. | One overall error hides whichever section still works. Binding here would spoil the testable factory. |
| 319–333 | Wires real service clients and Kafka's idempotent producer with the configured partitioner. Logs Redis and database client errors. | Per-request clients repeatedly connect. Changing the partitioner can move account keys. |
| 335–351 | Handles termination signals once and attempts all resource closures before exiting. | Fail-fast cleanup can leave resources open. Draining HTTP before disconnecting dependencies would alter shutdown timing. |
| 353–371 | Connects the producer, tolerates an admin warning, then listens. Fatal startup attempts cleanup and exits with failure. | Listening first can admit writes before Kafka is ready. Requiring admin would make monitoring a startup dependency. |
| 373–380 | Compares module and entry-point file URLs to start only when executed directly. | Unconditional startup opens sockets on test import. A separate CLI would add an entry point. |

## gateway/limit.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–9 | Reads Redis TIME, capacity, refill rate and the tenant's stored tokens/time. Microseconds let refill occur between whole seconds. | Separate read/spend calls can double-spend a token. Client clocks can disagree across gateway instances. |
| 11–19 | Starts a missing bucket full or replenishes one up to capacity. Negative elapsed time adds no tokens. | Removing the cap allows oversized bursts. Fixed windows simplify counting but allow bursts around reset boundaries. |
| 21–26 | Spends a token, saves the balance and timestamp, sets expiry after refill plus a buffer, and reports success. | Skipping the write permits repeated spending. Keeping idle buckets forever accumulates state. |
| 27–34 | Computes the deficit wait, rounds up and enforces a one-second minimum. Denied requests leave the hash unchanged. | An immediate hint can trigger wasteful retries. Persisting the denial would change writes and key lifetime. |
| 35–50 | Documents and validates the wrapper's positive finite inputs. A zero rate cannot produce a useful refill. | Accepting invalid inputs defers failure to Lua. An integer-only check would narrow existing inputs. |
| 51–64 | Lazily registers the single-key command, encodes the tenant key, executes the script and normalizes the returned tuple. | Changing the key strands live bucket state. Passing tuples through would couple route code to Redis response representation. |

## gateway/seen.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–2 | Loads TTL defaults of 86,400 seconds for done and 30 seconds for in-flight. | A shared TTL either prolongs crash recovery or shortens the cache window. |
| 4–16 | Atomically reserves a missing Redis key with digest, status, reply and lease expiry. A crash before send eventually frees it. | Separate existence and insert commands race. Bare SET NX would need a representation for the digest and cached response. |
| 18–31 | Checks the stored digest before state. Returns a mismatch, live lease, or saved response with a fallback. | Checking state first hides mismatches during publish. A key-only lookup cannot distinguish changed bodies. |
| 33–44 | Atomically stores done state with digest, response and expiry. Even an expired lease can produce a complete hash. | Writing only status can produce a digest-less hash. A compare-and-set with a unique owner would change late-publisher behavior. |
| 45–53 | Deletes only a matching in-flight hash. A done hash survives cleanup. | Unconditional deletion can erase completed results. Digest comparison can still match a newer lease for the same payload. |
| 55–63 | Encodes both identifiers for the Redis key and checks TTLs are positive integers. Component colons cannot become separators. | Raw concatenation can collide. Changing encoding would require migrating live keys. |
| 65–108 | Registers the check command on demand, serializes the response, normalizes the reply code and converts it to JavaScript flags or parsed data. | Swapping codes changes HTTP outcomes. Exposing codes would spread the Lua protocol into routes. |
| 110–137 | Lazily registers completion, validates TTL and writes the serialized response and digest. | Separate expiry and hash writes can leave partly updated state. Combining all three Lua commands would require a new multiplexing protocol. |
| 139–156 | Registers and invokes conditional delete with the same encoded key and digest. | A different key leaves the lease intact. Relying only on expiry delays retries after a known send failure. |

## gateway/publish.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–8 | Defines the publisher API and joins encoded tenant and account values. An embedded colon stays distinct from the separator. | Keying by transaction ID scatters an account's events. Keying by tenant concentrates every account of that tenant. |
| 9–20 | Awaits a single JSON message send with acks -1 so the gateway can complete the key after acknowledgement. | Ignoring the promise can acknowledge prematurely. Acks 1 waits for the leader only. The local single broker provides no replica durability gain with acks -1. A plain queue would need equivalent keyed ordering and replay semantics. |

## worker/main.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–24 | Imports Node and the database/broker clients and defines transient network and database error codes. A deadlock can retry without spending a poison-message attempt. | Removing classifications can treat recoverable errors as permanent. Retrying every error indefinitely can block the partition on a permanently invalid row. |
| 26–39 | Resolves database, broker, topic, group and retry settings. Only literal true enables the start-from-beginning option. | Moving to a new group changes offset continuity. Validating retry configuration more strictly would change the currently accepted environment inputs. |
| 41–57 | Checks Kafka input shape, nonblank identifiers and safe positive integer amount. A string amount goes to the invalid-payload path. | Skipping checks sends malformed data to PostgreSQL. HTTP validators would couple event validation to header rules. |
| 59–73 | Classifies transient errors by code, nested errors or known message text. | Code-only checks miss driver errors without stable codes. Text matching trades precision for coverage. |
| 75–90 | Copies account rows and sorts by tenant then account. Overlapping worker batches agree on row lock order within a tenant. | Encounter order can cause opposite lock orders. Locale-aware comparison introduces another ordering dependency. The current sort cannot rule out every deadlock. |
| 92–109 | Returns on empty input and retains the first event per tenant and idempotency key. | Last-wins changes which record supplies the effect. Passing all duplicates to SQL needs a way to select one payload per claim. |
| 111–125 | Deduplicates accounts, sorts them, builds matching parameter arrays and begins a transaction on one checked-out connection. | Misaligned arrays pair the wrong identifiers. Pool-level queries can use different sessions and lose the transaction boundary. |
| 127–144 | Initializes missing accounts and acquires SELECT FOR UPDATE locks in the supplied ordinal order. An overlapping updater waits. | Removing order allows inconsistent lock acquisition. Optimistic locking would require detecting competing writes and retrying them. |
| 146–158 | Claims tenant/key pairs with INSERT ON CONFLICT DO NOTHING and filters by rows actually returned. A committed replay does not qualify for a balance effect. | Checking first and inserting later introduces a race. Redis-only dedupe fails after expiry or worker replay. |
| 160–173 | Inserts the accepted ledger rows with aligned arrays and an ISO timestamp fallback. | Dropping the accepted filter can insert a replay. Per-row inserts are easier to trace but make more round trips. |
| 175–198 | Aggregates accepted deltas by account and applies one batched update. Two accepted rows for an account contribute their sum. | Including duplicate claims inflates balances. Individual updates add database work. A JavaScript sum can exceed the safe integer range even when its inputs are safe. |
| 200–212 | Commits claims and effects together. Failure attempts rollback, preserves the original error and releases the client. | Separate commits can leave a claim without its effect. Replacing a write error with a rollback error can misclassify retry behavior. |
| 214–240 | Publishes a DLQ envelope containing payload, error and time. Missing routing identifiers use unknown. | Resolving the source before the send can lose a failed record. Silently dropping it loses diagnostic context. |
| 242–262 | Supplies sleep and injectable KafkaJS hooks, clients and retry defaults. Tests can exercise a batch without connections. | Hard-coding clients would undermine focused tests. Removing the delay increases pressure during a database outage. |
| 263–300 | Scans a fetched partition batch, stops on shutdown or staleness, immediately dead-letters invalid input, and stages valid items. | This can resolve a later poison offset while an earlier valid record remains unwritten. Contiguous resolution would need different batching or offset tracking. |
| 302–308 | With no valid items, offers resolved offsets for commit and heartbeats. Otherwise retry keys combine topic, partition and offset. | Plain offset keys collide across partitions. Durable counters would survive restart but add state. |
| 310–324 | Saves valid data before resolving its offsets. Transient failures delay and rethrow without consuming DLQ attempts. | KafkaJS can commit already resolved progress on error, so the scan above can skip earlier unwritten records in a mixed batch. Reordering that scan would change behavior. |
| 326–354 | Isolates records after permanent batch failure. Successful items clear their counts. Transient errors delay, and an isolated permanent failure reaches the default limit of 5 before DLQ send and resolution. | Counting the whole failed batch penalizes healthy neighbors. Infinite retry preserves blocking order but can stall the partition. DLQ routing breaks end-to-end FIFO for the account. |
| 356–358 | Offers eligible offsets for commit and heartbeats. PostgreSQL COMMIT and Kafka offset commit are separate operations. | A crash between them can replay input. A cross-system atomic commit would need a different design, while the database claim handles repeat delivery here. |
| 360–383 | Builds the database and Kafka clients, creates process-local attempt state, and defines one-shot shutdown. | Restart loses counts. Persisting them would require a separate recovery policy. |
| 385–408 | Registers signals, connects Kafka, subscribes the group, and disables automatic batch resolution while passing KafkaJS hooks. | Auto-resolution can advance the batch end without explicit confirmation of each path. KafkaJS still manages commits of resolved offsets. |
| 410–420 | Guards direct startup and logs fatal failure before exit. | Unconditional startup would break isolated import tests. A separate executable would add a launch target. |

## schema.sql

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–6 | Creates accounts with tenant/account primary key and a nonnegative BIGINT balance defaulting to zero. The same account name can exist under different tenants. | Account-only identity merges tenants. Floating point trades integer precision for a larger magnitude range. |
| 8–13 | Stores a durable claim per tenant/key and a timestamp for when it was recorded. | Without uniqueness, concurrent claims can both succeed. Redis-only dedupe loses protection after expiry or cache loss. |
| 15–22 | Creates ledger rows keyed by transaction ID with required identifiers, positive BIGINT amount and a timestamp. | Removing the check makes SQL accept nonpositive amounts. Foreign keys would add database-enforced relationships the current schema leaves to the worker. |
| 24–26 | Adds an index on the same account columns as the primary key. | Removing this duplicate index leaves the primary-key index available for lookup. Keeping both costs storage and maintenance. |
| 27–29 | Indexes transactions by tenant, account and descending time for filtered recent reads. | Removing it leaves results intact but may make filtered queries scan and sort more rows. |
| 30–32 | Indexes tenant/key lookup, which the integration test uses. | Removing it can make lookups slower. Making it unique would introduce a second durable uniqueness rule on the ledger itself. |
| 33–34 | Indexes descending creation time for recent queries without account filters. | Without it, a recent-only request may sort more rows. A combined account index does not provide global time order. |

## docker-compose.yml

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–19 | Defines PostgreSQL 15 with configurable local credentials, host port, schema init mount, persistent data and readiness check. A fresh volume picks up the schema. | Reusing a volume does not rerun init SQL. Dropping persistence loses the local ledger on container replacement, while migrations could handle schema evolution. |
| 20–29 | Runs Redis 7 on the gateway's default port and tests readiness with PING. | Mapping another port requires matching app configuration. A persistent named volume would make local cache retention an explicit choice. |
| 31–44 | Runs Kafka 3.7 with one KRaft broker/controller, separate external, internal and controller listeners, and a single controller quorum member. Host clients get localhost while the init container gets the service name. | Advertising only localhost breaks the container client. Separate controllers would introduce a multi-node deployment. |
| 45–51 | Sets internal replication and minimum in-sync replicas to 1, removes the initial group delay and defaults to 3 partitions. | A higher minimum fails writes with only one in-sync replica. More partitions can enable more consumer concurrency but alter routing and deployment. |
| 52–57 | Checks that broker topic listing succeeds, with startup grace and retries. | A port-only check could pass before Kafka answers protocol requests. |
| 59–68 | Waits for Kafka health and creates both topics idempotently with 3 partitions and single replicas. The second create runs only if the first succeeds. | Depending on broker auto-creation leaves topic settings implicit. A production provisioner could own topic lifecycle separately. |
| 70–71 | Declares the PostgreSQL data volume. | Removing the declaration breaks that Compose mount. An anonymous data volume is harder to identify and reuse. |

## idempotency.test.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–11 | Imports assertions, process spawning and service clients. Defaults point to local services and the test gateway port. | Hard-coded addresses prevent isolated service runs. HTTP-only mocks cannot observe actual Kafka or ledger effects. |
| 13–35 | Stops child processes with a bounded wait, using taskkill on Windows or SIGTERM elsewhere. | Missing cleanup can leave the test port occupied. Unconditionally using SIGTERM loses the explicit Windows path. |
| 37–59 | Opens a DB pool and spawns real processes. Elevated bucket settings make the concurrency test about idempotency, and a fresh worker group reads from the beginning. | Default limits mix 429s into this test. Reusing a group can inherit previous offsets. |
| 61–72 | Forwards child logs, sets up a separate inspector group and creates unique test data. | An inspector in the same group can compete for messages. Reusing the key can exercise cached history. |
| 73–87 | Polls health up to 30 times with 400 ms between attempts. | Sending immediately can race startup. A fixed sleep either delays fast runs or fails on a slower one. |
| 89–117 | Builds the payload, subscribes the independent consumer and waits for group join. Collects only records for this tenant/key. | Counting all records confuses this run with history. Depending on existing topic emptiness makes reruns brittle. |
| 119–147 | Fires 10,000 concurrent requests, reads their responses, and requires only 202 or 409 with at least one 202. | Sequential requests miss the live lease race. Requiring all 202s rejects legitimate in-flight responses. |
| 149–161 | Replays the same fields in a changed order and checks that the 202 ID matches. | Checking status alone misses a fresh publish or changed response identifier. |
| 163–185 | Changes the amount with the same key to assert 422, then uses an invalid amount with a new key to assert 400. | Reusing the previous key for the invalid amount would make it harder to isolate what the test intends to exercise. |
| 187–214 | Polls for both Kafka and database results, then asserts one event, ledger row, key and the expected balance. | A single immediate read races the worker. The finite observation window establishes the assertions for this run. |
| 215–235 | Disconnects the inspector, deletes tenant rows, ends the pool and stops both children, logging cleanup errors independently. | Shared data would accumulate on disk. Deleting the whole topic or database would also affect unrelated work. |

## load_test.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–5 | Imports k6 tools and documents raising bucket limits for throughput measurement. | Default limits can measure throttling more than publishing. Bypassing Redis entirely would omit part of the intended ingestion path. |
| 6–15 | Sets a ramp to 50, then 100, then 0 VUs over 40 seconds and requires the HTTP failure rate below 1%. | A constant load would test a different shape. The threshold tracks HTTP failures and the status check is a separate metric. |
| 17–27 | Spreads VUs across 10 tenants, assigns one account per VU and generates a key from VU and iteration. Payloads post amount 10. | Reusing a single key benchmarks cached replies or live conflicts. Fresh keys between separate runs would require including a run identifier. |
| 29–38 | Sends JSON with matching headers to TARGET_URL or the default Docker-host URL. | Missing content type changes request parsing. Hard-coding the URL would prevent the same file from targeting a host process directly. |
| 40–43 | Records a check that the HTTP response is 202. | A 202 tests queue acceptance. Measuring database commit latency requires separate instrumentation. |

## README.md

| Lines | What and why, with an example | What becomes unclear and the alternative |
| --- | --- | --- |
| 1–4 | Names the project and describes the gateway, worker and operations console. | Omitting the console would leave its place in the repo unexplained. A full product introduction would duplicate later setup detail. |
| 5–32 | Explains environment settings, service startup, Node requirements and the two app processes. The console opens on the gateway port. | Skipping topic creation or workers can leave a broker-connected gateway without the expected processing path. A single launch script would need to own all process lifecycles. |
| 33–47 | Separates lint and unit checks from the service-backed full test. | Running the full command without services can fail on startup. Unit tests alone cannot observe cross-service effects. |
| 48–61 | Shows raised rate limits and the k6 command with an explicit endpoint. | Default limits can dominate the result. Using a worker benchmark instead measures a different stage. |
| 62–70 | Lists routes and key HTTP outcomes, including 409 in flight. | Ignoring 409 can make clients treat a temporary conflict like a payload mismatch. An API spec could formalize these contracts separately. |
| 71–113 | Diagrams the dependency paths, asynchronous handoff and DLQ. For example, the worker owns persistence while the gateway returns 202. | A synchronous-only diagram hides the buffering boundary. A sequence diagram would show acknowledgement order in more detail. |
| 114–122 | Orders validation, request throttling, lease, Kafka send, cache completion and eventual database write. | Losing this order obscures why a completed replay is meaningful. A response matrix could show more edge cases. |
| 123–129 | States intended delivery and dedupe behavior, the crash window and outage buffering. | Treating these as unconditional hides the mixed-batch offset caveat described above. A formal state machine could enumerate those boundary conditions. |
| 130–137 | Covers DLQ ordering, single-broker durability, Redis/DB retention, lag and process topology. | Omitting topology can overstate acks -1. Omitting TTL can imply permanent replay of the original ID. |
| 138–158 | Records the historical machine, workload and measured throughput and latency. Gateway throughput and worker throughput are separate measurements. | Quoting the figures without their pre-hardening scope implies a fresh result. Re-running would require defining the test environment again. |

## gateway/validation.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–3 | Imports crypto and sets the maximum identifier size to 128 characters. | Unlimited identifiers increase key and payload size. A byte-size limit would have different Unicode behavior. |
| 5–22 | Parses named positive safe integer settings and uses a fallback for empty or undefined input. | Treating invalid input as fallback can hide a bad deployment setting. Parsing with parseInt would accept partial strings. |
| 24–42 | Recursively sorts object properties, preserves array order and passes primitives through. Reordered JSON properties serialize consistently. | Raw JSON serialization makes property order significant. A standardized canonical JSON implementation would need an explicit compatibility decision. |
| 44–52 | Hashes canonical JSON to a SHA-256 hex string. | A digest of just the key cannot catch payload changes. Storing the full canonical body would use more Redis space for large payloads. |
| 54–63 | Rejects nonstrings and checks trimmed identifier length. | Accepting whitespace-only values creates empty normalized keys. Rejecting all surrounding whitespace changes existing normalization. |
| 65–90 | Documents the result shape, checks for a JSON object, and reconciles tenant and key headers against supplied body values. | Silently preferring a header would accept contradictory inputs. Requiring headers exclusively would lose body-only clients. |
| 92–109 | Requires four fields, validates identifier strings and enforces a positive safe integer amount. | Coercing numeric strings changes what clients can send. Passing unsafe integers can lose precision before persistence. |
| 111–121 | Returns normalized identifiers, the amount and the original body. Extra fields remain available for hashing. | Dropping the raw body changes digest equality. Mutating it could affect callers inspecting the original request. |

## unit.test.js

| Lines | What and why, with an example | What breaks and the alternative |
| --- | --- | --- |
| 1–20 | Imports Node's test/assert tools and gateway and worker functions. The entry-point guards let the tests import without launching servers. | Testing only from child processes would add service and startup overhead to each targeted assertion. |
| 22–78 | Implements an in-memory Redis stand-in with test controls and command-specific responses. A forced limiter or store outcome lets a route test hit one branch deterministically. | A stub that returns success for every call misses lease and failure branches. The stand-in cannot verify actual Lua atomicity or expiry timing. |
| 80–92 | Checks config parsing and canonical hashing, including reordered properties. | Omitting these assertions could let a parsing or hash compatibility regression through. The integration test exercises the HTTP surface instead. |
| 94–127 | Exercises identifier and amount validation, normalization, and header/body conflict handling. | Validating only a successful request misses which malformed inputs return a validation error. |
| 129–142 | Verifies limiter input checks and encoded Redis key inputs through a stub. | Testing only the tuple would miss key format changes. A live Redis test is needed for exact refill and Lua behavior. |
| 144–179 | Drives the lease wrapper through new, in-flight, done, mismatch and cleanup states. | Omitting conditional cleanup assertions could let completed responses be erased. Real expiry needs a live store. |
| 181–198 | Captures the producer call and asserts encoded key, topic, acknowledgements and serialized message. | A status-only HTTP test cannot isolate producer option changes. |
| 200–268 | Injects mock clients and checks static content and health states, including degradation. | Starting real servers makes forced dependency outcomes less deterministic. |
| 269–330 | Exercises bad amount, throttling, initial acceptance, reordered replay, mismatch and in-flight conflict. | Dropping the replay reply assertion could miss a different transaction ID. Concurrent service-backed tests complement these injected responses. |
| 332–366 | Forces Kafka failure and completion-write failure, then checks ledger and lag reads. A Kafka failure must remove the matching live key. | Treating both failures as identical would lose the distinction between an acknowledged message and a rejected send. |
| 368–387 | Tests worker validation, transient classification and deterministic account sorting. | Without named error cases, transient failures can silently start spending DLQ attempts. |
| 389–440 | Captures batch SQL and aggregate argument behavior and forces rollback failure. The original transaction error still surfaces. | A happy-path-only mock misses rollback precedence. A real SQL integration test verifies that PostgreSQL accepts the statements. |
| 442–495 | Sets up fake producer, batch callbacks and pool, then checks empty and malformed payload handling. | Silently resolving poison input would lose the DLQ record and context. |
| 497–521 | Forces transient failures repeatedly and checks that counts and DLQ sends do not increase. | Testing only the thrown error would miss permanent-budget consumption. |
| 523–593 | Simulates permanent SQL failures across partitions, checks independent counts, reaches the DLQ threshold and verifies fallback keys for missing metadata. | Counter keys without partition identity can merge unrelated failures. Broker-backed tests would additionally exercise actual offset persistence. |
