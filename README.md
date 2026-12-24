# Flashcart

**Learning Kafka and PostgreSQL by building an order system, putting it under load, and making it deal with failures.**

Flashcart is a Go API where an order is accepted over HTTP, sent through Kafka, and processed against inventory in PostgreSQL. Grafana shows what happens between the request arriving and the order reaching a final decision.

## Why I built this

I like learning by building systems and writing the code that makes them work. For this project, I wanted to understand Kafka and PostgreSQL through situations that come up in real systems: concurrent requests, duplicate events, limited inventory, slow processing, and process crashes.

Reading that Kafka provides at-least-once delivery is useful. Writing a consumer, killing the application, seeing a message again, and checking whether inventory was deducted twice makes that behavior concrete.

The same goes for database transactions. I wanted to know what happens when a reservation succeeds but saving the order status fails. Does the stock change survive? Can another request buy the same last item? What does the caller actually know if a connection breaks during a commit?

An inventory system gives those questions consequences I can inspect:

- If stock becomes negative, the concurrency logic is wrong.
- If a duplicate event deducts stock again, processing is not idempotent.
- If an accepted order disappears after a restart, work was not recorded durably.
- If the API responds quickly but orders remain pending, request latency alone is hiding the problem.

My approach is to turn those questions into scenarios, implement the behavior, test it, and watch the system while it runs. This repository is the result of that process, and a place to keep extending it.

## The scenario

Imagine a sale with 100 units available and 1,000 purchase attempts.

The API should accept valid orders for processing. The inventory worker should reserve only the stock that exists. Orders that cannot be fulfilled should reach a clear rejection state. Concurrent requests and repeated Kafka delivery should not change those rules.

An order has three states:

```text
pending → reserved
       └→ rejected
```

`202 Accepted` means the order has been saved for processing. It does not mean inventory has been reserved.

## Architecture

```mermaid
flowchart LR
    Client[Client / load generator] -->|POST /orders| API[Go HTTP API]
    API -->|Save pending order| DB[(PostgreSQL)]
    DB -->|Orders awaiting publication| Publisher[Background publisher]
    Publisher -->|order.placed| Kafka[(Kafka)]
    Kafka --> Consumer[Background consumer]
    Consumer -->|Reserve stock and save final status| DB
    Consumer -->|Commit offset after database commit| Kafka
    Client -->|GET /orders/id or GET /inventory| API
    API -->|Read current state| DB
```

The HTTP API, producer and consumer run as **three separate Go processes** in separate containers. Each owns its PostgreSQL pool. Only the two workers connect to Kafka. All three use the same database and order schema.

| Component | Responsibility |
| --- | --- |
| Go API | Validate requests, persist pending orders, return order status and inventory |
| PostgreSQL | Store orders, available inventory, reservations, and publication progress |
| Kafka | Store order events and track consumer-group progress |
| Background publisher | Publish saved orders and retry until PostgreSQL records the Kafka acknowledgment |
| Background consumer | Process events, finalize orders, and commit Kafka progress |
| Prometheus | Collect application and Kafka metrics |
| Kafka Exporter | Expose Kafka offsets and consumer lag |
| Grafana | Show traffic, outcomes, stock, and backlog over time |

The default Kafka topic is `flashcart.orders.v1`, with three partitions. The consumer group is `flashcart-inventory-v1`.

## Run locally

You need Docker with Compose. Go and Python are only needed for running the development commands and test scripts on your host.

```bash
docker compose up --build -d
```

Startup prepares the database schema, seeds 100 keyboards if the product does not already exist, and creates the Kafka topic. It does not reset existing inventory.

| Service | Address |
| --- | --- |
| Order API | http://localhost:8080 |
| Grafana dashboard | http://localhost:3000/d/flashcart |
| Prometheus | http://localhost:9090 |

Grafana is provisioned automatically and allows local viewer access without login.

Stop the stack with:

```bash
docker compose down
```

Named volumes preserve PostgreSQL data, Kafka data, and monitoring history across normal shutdowns.

## See where work waits

Open [Grafana](http://localhost:3000/d/flashcart). Stop the consumer and submit one order for an available keyboard.

```bash
docker compose stop consumer
curl -i http://localhost:8080/orders -H 'Content-Type: application/json' -d '{"product_id":"keyboard","quantity":1}'
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group flashcart-inventory-v1
```

The API returns a pending order. Allow a few seconds for publication. The producer continues appending records while the consumer is offline. Look for higher lag on the partition that received the order. Before the group's first commit Kafka may show a missing checkpoint.

```bash
docker compose start consumer
docker compose ps api producer consumer
```

Check the returned Location with GET. The consumer catches up and the order becomes reserved or rejected. To test the other boundary, stop the producer with `docker compose stop producer`, create another order, then use `docker compose start producer`. Watch unpublished orders accumulate in PostgreSQL while publication is stopped. These exercises use real local stock. For an isolated experiment use `python3 scripts/test_order_flow.py`.

To try three consumer processes sharing the same three partitions, use `docker compose up -d --no-deps --scale consumer=3 consumer`. Change 3 to 1 to return to the default. Keep a single producer because it polls a shared backlog without claiming rows.

## Use the API

### Create an order

```bash
curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"product_id":"keyboard","quantity":2}'
```

A successful response is `202 Accepted`:

```json
{
  "id": "order_...",
  "product_id": "keyboard",
  "quantity": 2,
  "status": "pending",
  "created_at": "...",
  "updated_at": "..."
}
```

The response also includes a `Location` header pointing to the order resource. The background worker may finish quickly enough that the first subsequent GET already shows a final state.

### Check its result

Replace `order_...` with the returned ID:

```bash
curl -sS http://localhost:8080/orders/order_... | python3 -m json.tool
```

A successful reservation has `status: "reserved"`. Insufficient stock produces:

```json
{
  "id": "order_...",
  "product_id": "keyboard",
  "quantity": 200,
  "status": "rejected",
  "reason": "insufficient_stock",
  "created_at": "...",
  "updated_at": "..."
}
```

### View remaining stock

```bash
curl -sS http://localhost:8080/inventory | python3 -m json.tool
```

```json
{
  "items": [
    {"product_id":"keyboard","available":98}
  ]
}
```

The example assumes an initial 100 units and one successful two-unit reservation.

### Responses and health

| Response | Meaning |
| --- | --- |
| `202` | Order saved as pending |
| `400` | Invalid input or malformed JSON |
| `404` | Unknown product, order, or endpoint |
| `405` | Unsupported HTTP method |
| `503` | The API could not complete a database operation |

Errors use a consistent envelope:

```json
{"error":{"code":"invalid_order","message":"..."}}
```

`GET /health` checks process liveness. It is not a readiness check for every dependency. `GET /metrics` exposes Prometheus metrics.

## What happens after POST /orders?

### 1. Save the request before returning

The API validates the product and quantity, generates an order ID and event ID, and inserts a pending order into PostgreSQL.

The saved row is the durable record of accepted work. A restart does not depend on recovering an in-memory queue.

### 2. Publish from the saved backlog

The publisher selects orders where `published_at IS NULL`, even if the consumer has already reserved or rejected them. It uses the original event ID for every retry and the order ID as the Kafka message key.

After Kafka acknowledges the write, it records publication in PostgreSQL. Failed attempts are retried.

This is an outbox-style approach implemented using the order row itself. There is no separate outbox table in this version. The application can recover unpublished work without pretending that a PostgreSQL write and a Kafka write are one transaction.

If Kafka accepts the event but the application fails before recording publication, the event can be published again. The consumer must therefore tolerate duplicates.

### 3. Process the event inside a database transaction

The consumer decodes and validates the event, then locks the matching order row with `SELECT ... FOR UPDATE`.

It verifies that the event matches the stored order. If the order is already reserved or rejected, it leaves that final decision unchanged.

For a pending order, inventory reservation and final order status are saved in the same transaction. If saving the final status fails, the stock deduction is rolled back too.

### 4. Reserve stock without overselling

Each reservation has a unique `order_id`. Matching duplicate attempts do not deduct stock again; conflicting reuse of the same order ID is rejected.

The stock change is conditional:

```sql
UPDATE inventory
SET available = available - $1
WHERE product_id = $2
  AND available >= $1;
```

The availability check and deduction happen in one database statement. If no stock row is updated, the tentative reservation is undone and the order is finalized as rejected.

The standalone reservation function owns its transaction. When called from order processing, a savepoint lets the caller include the reservation and order status in one outer transaction.

### 5. Commit Kafka progress afterward

Only after database processing succeeds does the consumer commit its Kafka offset.

```text
Database commit → Kafka offset commit
```

A crash between those steps can cause replay. The completed order and reservation records make that replay safe for inventory.

This is at-least-once event processing with idempotent business effects. It is not an exactly-once transaction spanning Kafka and PostgreSQL.

## What I am learning

### Kafka

- A topic stores events; a consumer group tracks an application's progress through them.
- Offsets are positions within partitions, not application event IDs.
- Message keys influence partition selection and keep related events together under a stable partitioning configuration.
- Ordering is within a partition, not across a whole topic.
- Reading an event and committing progress are different operations.
- A producer acknowledgment does not mean the consumer finished its business work.
- Retries and replay are expected behaviors that the application must handle.
- Consumer lag helps reveal work that is not yet covered by a committed checkpoint.

Each consumer process has one processing loop. Three partitions do not automatically create three parallel business-processing workers.

### PostgreSQL

- Transactions keep related state changes together.
- Primary keys and foreign keys enforce rules even under concurrent requests.
- Conditional updates protect stock without a separate read-then-write decision in Go.
- Row locks serialize competing decisions about the same order.
- Read Committed isolation works with these constraints and statements for this particular workflow.
- Savepoints allow a tentative reservation to be undone while the outer transaction records rejection.
- A database connection pool belongs to the application's lifecycle, not to one request.
- A commit failure can leave the caller uncertain about the outcome, so retries must preserve the business identity.

### Observability

I wanted to see the gap between accepting work and completing it. A low HTTP response time can coexist with a growing backlog. Watching both makes bottlenecks easier to reason about.

An out-of-stock rejection is also different from a server error. The first can be the correct business result; the second means the request could not be handled normally.

## Scenarios I recreate

| Scenario | Expected behavior | How it is exercised |
| --- | --- | --- |
| Many orders compete for limited stock | Stock never becomes negative | Concurrent database tests and HTTP load test |
| The same order event arrives twice | One reservation and one stock deduction | Database and end-to-end replay tests |
| An order ID is reused with different details | Explicit conflict | Reservation integration tests |
| An order requests more stock than exists | Rejected order; no leftover reservation | Order lifecycle and API flow tests |
| Saving final order status fails | Stock deduction rolls back | Database test injects a failing constraint |
| The consumer is killed with pending work | Work completes after restart | End-to-end test blocks a temporary reservation table, accepts work, kills and restarts only the consumer |
| A rejected event is replayed after restocking | The final rejection remains unchanged | Order lifecycle integration test |
| Requests arrive faster than processing | Backlog becomes visible and drains | Load test plus Grafana |

The tests use controlled conditions. They demonstrate specific properties; they do not establish that every distributed-system failure has been handled.

## Watch the flow in Grafana

Open http://localhost:3000/d/flashcart and keep the five-second refresh enabled.

| Panel | What I look for |
| --- | --- |
| Orders accepted per second | How quickly the API accepts work |
| POST response-time p95 | Whether request latency rises under load |
| HTTP errors per second | Whether requests fail at the API boundary |
| Pending orders | Accepted work still waiting for a final decision |
| Reserved and rejected orders | Whether work is reaching terminal outcomes |
| Available stock by product | Stock decreasing correctly and never becoming negative |
| Orders waiting to be published | Backlog between PostgreSQL and Kafka |
| Kafka consumer lag | Backlog between Kafka's end offsets and committed consumer progress |
| Kafka records per partition | Where published traffic is landing |
| API, database-metrics, and exporter health | Whether the measurements themselves are available |

The order and inventory panels reflect the current database. Prometheus keeps earlier samples after a load test clears the database. Worker counters reset when a process restarts.

Prometheus samples periodically, and rate panels smooth traffic across a time window. Very short bursts may not show their exact instantaneous peak. Grafana's histogram-based p95 is an estimate; the load script computes its client latency percentiles from individual measurements.

These are metrics dashboards. Distributed tracing and centralized log search are not part of the current setup.

### Checkpoint 9 — Where does the consumer spend its time?

Start three workers with `docker compose up -d --build --wait --scale consumer=3`. In [Prometheus targets](http://localhost:9090/targets), look for three healthy `flashcart-consumer` endpoints. Prometheus resolves the Compose service name every five seconds and scrapes each container's internal port 9091. Allow two scrapes before sending a burst so the rate graphs have a baseline.

Open [Flashcart in Grafana](http://localhost:3000/d/flashcart) and scroll below the partition graphs.

| Panel | How to interpret it |
| --- | --- |
| Consumer scrape health | Compare discovered and healthy endpoints with the intended replica count. An idle replica can still be healthy. |
| Consumer throughput | Counts records after successful processing, before offset submission. Replays count again. Compare the group rate and individual workers with lag per partition. |
| Mean time per attempt | Compares `store.Process` (including pool acquisition, SQL and the transaction) with `reader.CommitMessages`. Synchronous mode waits for Kafka acknowledgment. Periodic mode measures local queue submission. The means use the total recorded time divided by the number of attempts across all workers. |
| Order processing latency and Kafka offset commit latency | p50, p95 and p99 come from histogram buckets across replicas. Failed attempts count. Idle windows have no percentiles. Fetching, decoding and retry backoff fall outside both timers. |
| Consumer retries per second | Tracks extra processing and offset commit attempts independently. A rejection for insufficient stock counts as a completed business decision. |
| Consumers waiting on PostgreSQL locks and oldest active PostgreSQL lock wait | The API samples blocked sessions tagged `flashcart-consumer` and the age of their oldest current wait. A short wait can start and end between scrapes. |

For a local comparison, I used 5,000 orders, 100 clients, 500 total units and three consumers per run. I took the change in each histogram's sum and count between the idle baseline and the first scrape covering all 5,000 commits.

| Products | Mean processing | Mean offset commit | Time until all decisions observed |
| ---: | ---: | ---: | ---: |
| 1 | 1.67 ms | 6.37 ms | 14.78 s |
| 10 | 1.58 ms | 6.13 ms | 14.62 s |
| 100 | 1.70 ms | 6.27 ms | 14.68 s |

Each run produced 500 reservations, 4,500 rejections and zero retries. Synchronous offset commits took about 79% of the time inside the two calls. Workers ran concurrently, so their summed time exceeds the elapsed time. The script polls PostgreSQL for decisions, which can finish before the last Kafka offset commit.

### Checkpoint 10 — Offset commit intervals

Run `KAFKA_COMMIT_INTERVAL=100ms docker compose up -d --build --scale consumer=3` to enable periodic commits. Use `0` for synchronous commits. The **Kafka commit interval by consumer** panel displays each replica’s setting. Compare throughput with consumer lag to see how far Kafka’s recorded progress trails processing. Application retry counters cover errors returned to the caller. Check `docker compose logs consumer` for background commit failures.

## Run a load scenario

**Every run clears all local Flashcart orders, reservations and inventory, including manual orders and the seeded `keyboard` product.** Wait for the previous run to finish and Kafka consumer lag to reach zero before starting another run. Kafka offsets, monitoring history and saved JSON reports persist across runs.

```bash
python3 scripts/load_test.py --orders 1000 --users 50
```

The script resets the tables and seeds the new inventory in one transaction. By default it creates one `loadtest_...` product with 100 units, then submits 1,000 one-unit orders with up to 50 concurrent clients. Use `--products` to split stock and orders across multiple products.

Expected final state for that product:

```text
100 reserved orders
900 rejected orders
0 pending orders
0 units available
100 reservation rows
```

Test data remains available so the dashboard can be inspected afterward. Reports are saved under `load-results/`, which is ignored by Git.

For a longer experiment:

```bash
python3 scripts/load_test.py --orders 5000 --users 100 --stock 500
```

### One measured local run

A recorded 1,000-order run with 50 concurrent clients produced:

| Measurement | Result |
| --- | ---: |
| HTTP requests accepted | 1,000 |
| Reserved / rejected | 100 / 900 |
| Pending at completion | 0 |
| Successful POST latency p50 | 10.41 ms |
| Successful POST latency p95 | 19.81 ms |
| Successful POST latency p99 | 23.60 ms |
| All final decisions observed after | 8.29 s |

These are results from one local run, not throughput guarantees or a production capacity estimate. The generator and services shared the same machine. Completion was polled once per second. `--users` means concurrent request workers, not authenticated users or complete browser sessions.

The useful result is not just a fast HTTP response: all accepted work reached a decision, and stock accounting remained correct.

## Working with SQL

The API, producer, consumer and database metrics use sqlc with pgx/v5. The generated Go files live in the repository, so building and running Flashcart only requires the existing dependencies.

1. Edit a named query in `db/queries/`. sqlc reads the table definitions from `db/init/`.
2. Run `make sqlc` from the repository root with sqlc v1.31.1 to regenerate and check the queries.
3. Update the Go callers, run the tests and commit the SQL and generated files together. Regeneration leaves the running database unchanged.

To trace a reservation, start with `DecreaseInventory` in `db/queries/inventory.sql`. Its `:execrows` annotation makes sqlc return the number of rows updated. If zero rows change, the reservation code rolls back the tentative insert and reports insufficient stock.

Go owns transaction boundaries. In `Process`, `WithTx(tx)` binds the order lock and status update to the same pgx transaction. `ReserveInTx` runs the inventory queries inside a savepoint on that transaction. The outer commit makes the order decision and stock change durable together.

## Run the tests

Unit tests:

```bash
go test ./...
```

Database integration tests, including concurrent reservations and transaction rollback:

```bash
TEST_DATABASE_URL='postgres://flashcart:flashcart_local@localhost:5432/flashcart?sslmode=disable' \
  go test -race ./internal/inventory ./internal/orders
```

Full HTTP → Kafka → PostgreSQL flow:

```bash
python3 scripts/test_order_flow.py
```

The integration tests require the local dependencies to be running. They use temporary schemas; the full-flow test also creates a temporary topic, group, and three processes. Those resources are cleaned up afterward. Unlike the load test, this test does not retain its test orders for the dashboard.

## Repository guide

```text
cmd/api/main.go                  HTTP server and schema setup
cmd/producer/main.go             PostgreSQL backlog to Kafka
cmd/consumer/main.go             Kafka to inventory and order status
internal/app/app.go              Per-process pool and signal handling
internal/api/handler.go          HTTP routes and JSON responses
internal/events/order.go         Event contract and validation
internal/orders/store.go         Order persistence and lifecycle transaction
internal/inventory/reserve.go    Reservation rules and stock deduction
internal/messaging/workers.go    Kafka publication, consumption, and commits
internal/telemetry/metrics.go    HTTP and database metrics
internal/telemetry/consumer.go   Consumer throughput, retries and timing histograms
db/init/                       Schema and seed SQL
db/queries/                    Named SQL queries for sqlc
internal/dbsql/                Generated pgx/v5 methods and types
monitoring/                     Prometheus and Grafana configuration
scripts/test_order_flow.py      Isolated end-to-end correctness test
scripts/load_test.py            Concurrent traffic and outcome checks
```

Start reading at the HTTP handler, follow `Create()` into order persistence, then follow the publisher and consumer into `Process()` and inventory reservation.

## Development configuration

To run Go directly on your host:

```bash
docker compose stop api producer consumer
docker compose up -d postgres kafka
go run ./cmd/api
```

Once the API has prepared the database, start `go run ./cmd/producer` and `go run ./cmd/consumer` in separate terminals. Local defaults work without environment variables. The app supports these overrides:

| Variable | Local default |
| --- | --- |
| `DATABASE_URL` | `postgres://flashcart:flashcart_local@localhost:5432/flashcart?sslmode=disable` |
| `HTTP_ADDR` | `127.0.0.1:8080` |
| `KAFKA_COMMIT_INTERVAL` | `0` (synchronous) |
| `CONSUMER_METRICS_ADDR` | `127.0.0.1:9091` |
| `KAFKA_BROKER` | `localhost:9092` |
| `KAFKA_TOPIC` | `flashcart.orders.v1` |
| `KAFKA_GROUP` | `flashcart-inventory-v1` |

The provisioned Prometheus configuration targets Compose services. For direct host runs, set a different `CONSUMER_METRICS_ADDR` for each worker and start it with `PGAPPNAME=flashcart-consumer` so the lock gauges recognize its database sessions. Inspect the first worker at `http://127.0.0.1:9091/metrics`.

## Scope and next experiments

This is a local learning system. Its current boundaries are intentional:

- One Kafka broker and replication factor one; broker failover has not been demonstrated.
- One consumer by default. Throughput with multiple replicas still needs measurement.
- Each POST creates a new order. HTTP idempotency keys are not implemented, even though Kafka replay is safe for existing orders.
- One product per order; no multi-product checkout, payment, cancellation, or reservation expiry.
- Infrastructure credentials and anonymous Grafana viewing are configured for localhost development.
- Malformed events stop the consumer process; processing errors retry the current record. There is no dead-letter queue or complete poison-message policy yet.
- The API needs PostgreSQL at startup. Both workers also require Kafka. Durably pending work survives interruption, but availability during every dependency failure is not guaranteed.
- Order counts are queried for dashboard metrics; that approach should be revisited as retained data grows.

The next scenarios I want to explore are multiple consumer instances and rebalances, skewed traffic and hot partitions, deliberate dependency outages, schema evolution, and safe replay into another projection. Each should start with a concrete question, a small implementation, and a test that makes the behavior visible.
