# event-modernization

**Before/after: turning a synchronous order → payment → fulfilment → notification HTTP chain into an event-driven system with a transactional outbox, Kafka (Redpanda), idempotent consumers, retries, dead-letter topics and replay — with the numbers measured on both.**

This is about *internal* service-to-service messaging and consistency: how state changes in one service reliably become work in another, without distributed transactions and without one sick service taking the others down. (Outbound webhook delivery to third parties is a different problem; see [HookRelay](https://github.com/pradeepkr93m/hookrelay).)

## Summary

| | before/ | after/ |
|---|---|---|
| Coupling | Every hop waits for the next (HTTP, 5 s timeout per hop) | Services only talk to Kafka; no service calls another |
| One service down for 60 s | Every order in that window fails, and some leave money captured behind an order marked FAILED | Orders are still accepted; work queues up as consumer lag and drains after recovery |
| Consistency | Each service commits, then calls the next: partial failures leave orphans | State change + event commit in one Postgres transaction (outbox); consumers dedupe in the same transaction as their writes (inbox) |
| Failure handling | Whatever the caller does with a 502 | Retry topic with exponential backoff + jitter, then a per-group DLQ, then the replay CLI |
| Backpressure | None: slow downstream = threads/sockets pile up upstream | Bounded handler concurrency; the order API sheds load (429) when consumer lag crosses a high watermark |
| Observability | HTTP spans and per-hop latency | One trace from `POST /orders` through all four services *across the outbox*; lag, DLQ depth, retries, outbox backlog in Prometheus/Grafana |

## Before: a synchronous chain

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order
    participant P as payment
    participant F as fulfilment
    participant N as notification
    C->>O: POST /orders
    O->>O: INSERT order (PENDING)
    O->>P: POST /payments
    P->>P: call PSP, INSERT payment (CAPTURED)
    P->>F: POST /shipments
    F->>F: INSERT shipment
    F->>N: POST /notifications
    N->>N: call email provider, INSERT notification
    N-->>F: 201
    F-->>P: 201
    P-->>O: 201
    O->>O: UPDATE order COMPLETED
    O-->>C: 201
    Note over P,N: If N is down, step 7 fails, every caller returns 502 and the<br/>order is marked FAILED, but the payment (4) and shipment (6) are already committed.
```

Each service commits its own row, then calls the next one and waits. The response time is the sum of every hop, availability is the product of every hop, and a failure late in the chain leaves earlier commits behind with nothing to repair them. [`before/services.ts`](before/services.ts) is written the way this code usually looks, without straw-manning it: per-hop timeouts, proper error mapping, its own schema per service.

## After: outbox → Kafka → inbox

```mermaid
flowchart LR
    client([Client]) -- "POST /orders → 202" --> order

    subgraph order[order-svc]
      direction TB
      oapi[HTTP API<br/>+ admission control] --> otx[("orders + outbox<br/>one transaction")]
      otx -. NOTIFY / poll .-> orelay[outbox relay]
    end

    subgraph kafka[Redpanda]
      direction TB
      t1[[orders.events]]
      t2[[payments.events]]
      t3[[fulfilment.events]]
      t4[[notifications.events]]
      rt[[&lt;group&gt;.retry]]
      dlq[[&lt;group&gt;.dlq]]
    end

    orelay -- "key = orderId" --> t1
    t1 --> payment[payment-svc<br/>inbox + payments + outbox] --> t2
    t2 --> fulfilment[fulfilment-svc<br/>inbox + shipments + outbox] --> t3
    t3 --> notification[notification-svc<br/>inbox + notifications + outbox] --> t4
    t2 -- PaymentDeclined --> notification
    t2 & t3 & t4 -- status projection --> order

    payment & fulfilment & notification -. "transient error" .-> rt
    rt -. "after backoff" .-> payment & fulfilment & notification
    rt -. "attempts exhausted / permanent" .-> dlq
    replay{{replay CLI}} -- "dlq / time window" --> rt
    dlq --> replay
```

Every service is the same shape ([`after/runtime.ts`](after/runtime.ts)): a Postgres schema with its business tables plus `outbox` and `inbox`, an outbox relay, and a Kafka consumer. No service calls another.

- **Transactional outbox** ([`after/lib/outbox.ts`](after/lib/outbox.ts), [`relay.ts`](after/lib/relay.ts)). The order row and its `OrderPlaced` event are written in one transaction, so there is no "saved but never announced" or "announced but rolled back". The relay selects unpublished rows `FOR UPDATE SKIP LOCKED`, sends them with an idempotent producer (`acks=all`), and marks them published in the same transaction. A trigger `NOTIFY`s the relay on commit, so it does not wait for the next poll (tested: it publishes within the 5 s test window although its poll interval is set to 60 s). By default a transaction-scoped advisory lock keeps one active relay per schema, which preserves per-aggregate order; extra replicas are hot standbys. Published rows are deleted after an hour.
- **At-least-once, on purpose.** If the relay dies after Kafka acks but before `COMMIT`, the batch goes out again. A test kills it at exactly that point and checks the event appears twice with the same id.
- **Idempotent consumers** ([`after/lib/inbox.ts`](after/lib/inbox.ts)). The consumer inserts `(group, event_id)` into its inbox *in the same transaction* as its side effects and its own outbox events. A duplicate hits the primary key and does nothing; if the handler throws, the inbox row rolls back with everything else, so a retry runs it again. Ten concurrent copies of one event → exactly one runs (tested). Unique constraints on `payments.order_id` etc. are a second line of defence.
- **Retries with backoff, then a DLQ** ([`after/lib/consumer.ts`](after/lib/consumer.ts)). A transient failure republishes the message to `<group>.retry` with `x-attempt` and `x-not-before` (exponential, capped, equal jitter: 1 s, 2 s, 4 s, 8 s … ≤ 15 s); the consumer waits out the delay while still heartbeating. After `RETRY_MAX_ATTEMPTS` (5), or straight away for a `PermanentError` or an unparseable message, it goes to `<group>.dlq` with the reason. Retry and DLQ topics are **per consumer group**, so when payment-svc fails an event, fulfilment-svc never sees it twice. A failing event leaves its partition, so the events behind it keep flowing (tested).
- **Backpressure.** Handler concurrency is bounded (`CONSUMER_CONCURRENCY`, a semaphore over all partitions). The order API watches consumer-group lag and **sheds load with 429 + `Retry-After`** once lag crosses `SHED_LAG_HIGH` (50,000), reopening only below `SHED_LAG_LOW` (10,000) so it does not flap. Without this, an outage turns into an unbounded backlog. The thresholds sit above the backlog of a 60 s outage at 100 req/s, so the results below show absorption, not shedding; set them lower to watch it shed.
- **Replay CLI** ([`after/cli/replay.ts`](after/cli/replay.ts)):

  ```bash
  npm run replay -- status                                   # lag + DLQ depth per group
  npm run replay -- peek --group payment-svc                 # what died and why
  npm run replay -- dlq  --group payment-svc [--limit 100] [--dry-run]
  npm run replay -- window --group payment-svc --topic orders.events \
      --from 2026-12-22T14:00:00Z --to 2026-12-22T14:05:00Z [--type OrderPlaced] [--dry-run]
  ```

  Both re-drive commands publish into `<group>.retry`, so only the named group sees the events again and its inbox drops anything already processed: replaying too much is safe. The DLQ cursor is the committed offset of `replay-cli.<group>`, so running it twice re-drives nothing the second time, and an interrupted run resumes where it stopped. `window` resolves offsets by timestamp; it is for backfilling a group that skipped events (e.g. a new handler for an event type it used to ignore). It deliberately does not bypass the inbox: "process this payment again" is not something a replay tool should do.
- **Traces cross the outbox** ([`after/lib/tracing.ts`](after/lib/tracing.ts)). The W3C `traceparent` of the request is stored in the outbox row, becomes the parent of the relay's producer span, travels in Kafka headers, and parents the consumer span, whose own outbox rows carry it on. One `POST /orders` is one trace across all four services (checked in Jaeger: 49 spans, 4 services). Auto-instrumentation alone cannot do this: it loses the context at the database.

### Why Kafka (Redpanda) and not RabbitMQ

| Need here | Kafka / Redpanda | RabbitMQ (classic/quorum queues) |
|---|---|---|
| Replay a **time window** | Retained log; offsets by timestamp (`fetchTopicOffsetsByTimestamp`) | Acked messages are gone; you would need RabbitMQ Streams, i.e. a log |
| Per-order ordering with parallelism | Partition by `orderId` | Single active consumer per queue, or consistent-hash exchange plugin |
| Lag as a backpressure signal | `high watermark − committed offset`, per group | Queue depth per queue, fine, but per-consumer-group views need a queue per group |
| Many independent consumers of one event | Consumer groups, no fan-out config | Exchange + a queue per consumer |
| Delayed retry | Not built in → retry topic with `x-not-before` | Built in (TTL + DLX, or the delayed-message plugin) |

Replay and lag-driven backpressure are central to this project, so a log wins. RabbitMQ would have made delayed retries simpler. Redpanda speaks the Kafka protocol, runs as one container with no ZooKeeper/KRaft setup, and starts in seconds in CI; production could equally be Apache Kafka or MSK with no code change. Client: [kafkajs](https://kafka.js.org) (pure JS, simple to build anywhere; it is in maintenance mode, and `@confluentinc/kafka-javascript` is the obvious swap for production).

## Results (measured)

**Method.** [`tools/scenario.ts`](tools/scenario.ts) drives the order API at a **constant 100 orders/s** with an open-model load generator ([`tools/loadgen.ts`](tools/loadgen.ts): requests fire on schedule whatever the server does, so a slow server cannot hide its own latency). Fault runs last 150 s, and the fault starts at t=30 s and lasts 60 s. "Down" is `docker compose stop` + `start` of one container. "Slow" adds 2,000 ms inside the service, and "errors" makes it fail 100% of the time. After each run the runner reads the end state from Postgres. For after/ it also waits until every accepted order has finished, and in the errors run it re-drives the DLQ with the replay code. Each architecture ran alone on the same Colima VM (4 vCPU, 4 GiB, Apple M5), with tracing on. The simulated PSP call takes 30 ms and the email call 20 ms. Raw data: [`results/*.json`](results); [`scripts/benchmark.sh`](scripts/benchmark.sh) reproduces all of it. Every scenario ran once, so treat small differences as noise.

| scenario | requests | API error rate | API p95 (ms) | API p99 (ms) | orders finished | end-to-end p95 (ms) | paid but reported failed / dup payments | drained at (s) | peak lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| after-baseline | 6000 | 0.0% | 2.3 | 4.1 | 6000 / 6000 | 273.1 | 0 | 61.031 | 23 |
| after-notification-down | 15000 | 0.0% | 2 | 3.3 | 15000 / 15000 | 60904.5 | 0 | 171.08 | 11887 |
| after-notification-slow | 15000 | 0.0% | 2 | 3.7 | 15000 / 15000 | 58160 | 0 | 165.067 | 11620 |
| after-payment-down | 15000 | 0.0% | 1.9 | 3.9 | 15000 / 15000 | 57782.4 | 0 | 172.082 | 6060 |
| after-payment-errors | 15000 | 0.0% | 1.9 | 3.6 | 15000 / 15000 | 135737 | 0 | 186.518 | 1977 |
| before-baseline | 6000 | 0.0% | 56.5 | 60.5 | 6000 / 6000 | 56.5 | 0 | – | – |
| before-notification-down | 15000 | 40.4% | 57.9 | 72.6 | 8938 / 15000 | 57.9 | 6062 | – | – |
| before-notification-slow | 15000 | 0.0% | 2055.7 | 2058.5 | 15000 / 15000 | 2055.7 | 0 | – | – |
| before-payment-down | 15000 | 40.3% | 56.2 | 59.9 | 8956 / 15000 | 56.2 | 2 | – | – |
| before-payment-errors | 15000 | 40.0% | 56.7 | 59.7 | 9000 / 15000 | 56.7 | 0 | – | – |

How to read it:
- **API** columns are what the client saw on `POST /orders`: 201 after the whole chain for before/, 202 after the outbox commit for after/.
- **orders finished**: before/ counts 201 responses. after/ counts orders that reached `COMPLETED`/`DECLINED`, i.e. the customer was notified.
- **end-to-end p95**: before/ is the API latency, since the response *is* the end. after/ is `completed_at − created_at` from the database.
- **paid but reported failed**: before/ counts orders whose payment was captured but which ended `FAILED`. after/ counts captured payments with no shipment plus duplicate payments.
- **peak lag** is the highest total lag of any one group (summed over the topics it consumes), sampled every second.

**What one service down for 60 s does.** Successful `POST /orders` per 10 s, payment service stopped from 30 s to 90 s:

```mermaid
xychart-beta
    title "Orders accepted per 10 s: payment down 30–90 s"
    x-axis "seconds" [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120, 130, 140]
    y-axis "orders" 0 --> 1100
    line [1000, 1000, 1000, 8, 0, 0, 0, 0, 0, 948, 1000, 1000, 1000, 1000, 1000]
    line [1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000]
```
(upper, flat line: after/; the line that drops to zero: before/.)

Findings:
1. **Outage containment.** With payment or notification down for 60 s, before/ failed **40%** of all requests: every order in the window, about 6,000. after/ failed **none**. It accepted all 15,000, queued the work as lag (peak 6,060 messages for payment, 11,887 for notification), and finished every order once the service came back. The last order finished at t=172 s and t=171 s, i.e. about 80 s after recovery. That catch-up is bounded by partitions × per-message latency (see Trade-offs).
2. **Consistency.** With notification down, before/ captured the payment and created the shipment for **6,062 orders it then reported as FAILED**: money taken, failure shown, nothing to repair it. With payment down, it was 2 (requests in flight when the container was killed). after/ had **0** in every run, with no duplicate payments or notifications.
3. **Slow dependency.** +2 s in notification pushed before/'s p95 for *every* order to **2,056 ms**. At 100/s nothing timed out (5 s hop timeout), but every upstream service held a request open for 2 s, and a slower service or a higher rate would turn that into timeouts. after/'s API p95 stayed at **2 ms**; the cost moved to end-to-end time for orders in and behind the slow window.
4. **Retries + DLQ + replay.** Payment failing 100% for 60 s: before/ lost 6,000 orders (the client gets a 502 and must retry on its own). after/ retried with backoff. Events whose 5 attempts all fell inside the outage (**2,486**) went to `payment-svc.dlq`, and the rest succeeded on a later attempt. Once the fault cleared, the runner re-drove the DLQ and **all 15,000 orders completed**, with no duplicate payments. End-to-end p95 (136 s) is dominated by those DLQ'd orders waiting for the replay.
5. **The price: end-to-end latency when healthy.** Baseline end-to-end p95 is **273 ms** for after/ against **56 ms** for before/. The client gets its answer far sooner (API p95 2.3 ms vs 56.5 ms), but the order is *done* later: four relay hops and four consumer fetches cost more than four HTTP calls.

Measuring found one bug in the after/ design. kafkajs commits offsets only at the end of a fetched batch by default. After an outage a batch was about 1,000 messages per partition, so the lag metric stayed frozen for about 30 s while work was actually flowing, and a crash mid-batch would have redelivered all of it. The consumer now commits every second or every 100 messages, and the after/ numbers above were measured after that fix.


## Run it

Requirements: Docker with Compose v2, Node 22+.

```bash
npm ci && npm run build
docker compose --profile after up -d --build --wait     # or --profile before
node dist/tools/smoke.js after                         # 20 orders, waits for all to finish
```

| | URL |
|---|---|
| Order API (after / before) | http://localhost:5001/orders · http://localhost:4001/orders |
| Grafana dashboard | http://localhost:3300/d/event-modernization |
| Jaeger | http://localhost:16686 |
| Prometheus | http://localhost:9090 |

```bash
curl -s -XPOST localhost:5001/orders -H 'content-type: application/json' -d '{"customerId":"c1","amountCents":2500}'
curl -s localhost:5001/orders/<orderId>        # PLACED → PAID → FULFILLED → COMPLETED
```

Faults and load (the replay CLI and scenarios run on the host and reach Kafka on `localhost:19092`):

```bash
node dist/tools/fault.js down    after-payment --for 60             # docker compose stop/start
node dist/tools/fault.js latency after-notification --ms 2000 --for 60
node dist/tools/fault.js error   after-payment --rate 1 --for 60
node dist/tools/loadgen.js --url http://localhost:5001/orders --rate 100 --duration 60
KAFKA_BROKERS=localhost:19092 npm run replay -- status
./scripts/benchmark.sh                                             # every scenario below, ~30 min
```

Tests need Postgres on `localhost:55432` and Kafka on `localhost:19092`, which `docker compose up -d postgres redpanda` (with `--profile after`) provides:

```bash
npm test          # 30 tests: unit + integration against real Postgres and Redpanda
```

| Test file | Covers |
|---|---|
| [`outbox-relay.test.ts`](after/test/integration/outbox-relay.test.ts) | rollback leaves no event; publish + mark; per-key order; 4 concurrent relays publish each row exactly once (ordered and unordered); broker down → rows wait; crash between ack and commit → duplicate with same id; NOTIFY wake-up; trace context survives the outbox |
| [`inbox.test.ts`](after/test/integration/inbox.test.ts) | repeated delivery runs once; dedup is per group; failed handler leaves no inbox row; 10 concurrent copies → 1 runs |
| [`consumer.test.ts`](after/test/integration/consumer.test.ts) | dedup on the Kafka path; transient failure → retry topic with backoff → success; exhausted → DLQ with reason; permanent and unparseable → DLQ without retries; a failing event does not block its partition; emitted events roll back with the handler |
| [`replay.test.ts`](after/test/integration/replay.test.ts) | DLQ re-drive after the fix, `--limit`, `--dry-run`, second run re-drives nothing; replaying an already-processed event is a no-op; window replay picks only the window and the requested type, and is idempotent |
| [`unit/`](after/test/unit) | backoff schedule, admission hysteresis, semaphore bound |

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs typecheck, build and the full suite against Postgres 16 and Redpanda, then brings up both compose profiles and runs the smoke test against each.

## Observability

![Grafana dashboard](docs/grafana-dashboard.jpg)

The dashboard ([`observability/grafana/dashboards/event-flow.json`](observability/grafana/dashboards/event-flow.json), provisioned automatically) opens with the four numbers that say whether the after/ system is healthy: DLQ depth, max consumer lag, outbox backlog, and whether the API is shedding load. Below: API latency and status codes for both architectures, lag per group/topic, messages by outcome (`processed`, `duplicate`, `retried`, `dead_lettered`, `ignored`), retries by attempt, outbox publish delay, event age when handled, handlers in flight, and per-hop latency for before/.

| Metric | Meaning |
|---|---|
| `consumer_group_lag{group,topic}` | high watermark − committed offset |
| `dlq_depth{group}` | dead letters not yet replayed |
| `consumer_retries_total{group,attempt}` / `consumer_dead_lettered_total{group,reason}` | retry and DLQ traffic |
| `consumer_messages_total{group,topic,outcome}` | includes inbox `duplicate`s skipped |
| `outbox_pending`, `outbox_oldest_unpublished_age_seconds`, `outbox_publish_delay_seconds` | relay health: is the outbox draining, and how fast |
| `event_end_to_end_seconds{group,type}` | event age when a consumer finished it |
| `admission_shedding`, `admission_rejected_total` | load shedding at the edge |
| `http_server_duration_seconds`, `http_client_duration_seconds` | API latency; per-hop latency in before/ |

Logs are JSON lines stamped with `trace_id`.

## Trade-offs

- **It adds operational complexity, and that complexity is only safe if observability keeps up.** The before/ system fails loudly: the client gets a 502. The after/ system fails *quietly*: the API keeps returning 202 while lag grows, retries churn and the DLQ fills. Without lag, DLQ-depth and outbox-age alerts, "accepted" can silently mean "stuck for hours". There is more to run, too: a broker, retry and DLQ topics per group, outbox cleanup, inbox retention, a replay runbook.
- **Slower end to end when everything is healthy.** The measured end-to-end p95 is several times the synchronous chain's (see results): four relay hops and four consumer fetches cost more than four HTTP calls. Users see a fast 202 and the final state later, so the product has to be designed for "your order is being processed".
- **Eventual consistency.** `GET /orders/:id` can say `PLACED` while payment has already been captured. Anything that needs a read-your-writes view has to read the right projection or wait.
- **At-least-once everywhere.** Every handler must be idempotent, and the inbox only covers Postgres writes. External calls (the PSP) need the event id as an idempotency key, or a crash between the call and `COMMIT` charges twice.
- **Ordering is per key, and retries break it.** A retried event is handled after newer events for the same order. Here each topic carries one event per order, so it does not matter; flows with several events per key need versioned or monotonic updates (the order projection only moves status forward for this reason).
- **Catch-up is limited by partitions.** Each partition is handled in order, so recovery speed after an outage is roughly partitions ÷ per-message latency. With 6 partitions and a 30 ms PSP call, payment-svc drained its 60 s backlog at roughly 150 messages/s while 100/s kept arriving (derived from the payment-down run: peak lag 6,060 at t=92 s, empty at t=172 s). More partitions, or concurrency per key within a partition, would speed it up.
- **The inbox grows.** It needs a retention window longer than any replay you will ever run, or old events become replayable twice.
- **Relay ordering vs throughput.** One active relay per schema keeps order; `ordered: false` lets replicas share the work but can reorder events for one aggregate.

## Verification status

Verified on this machine (Apple M5, macOS, Colima VM with 4 vCPU / 4 GiB running Docker):
- `npm run typecheck`, `npm run build`, and all 30 tests against Postgres 16 and Redpanda 24.2 in containers.
- `docker compose --profile after up --wait` and `--profile before`; the smoke test; the replay CLI (`status`, `peek`, `window --dry-run`, `dlq` inside the scenario runs); traces in Jaeger; the Grafana dashboard and every metric it queries.
- Every number in Results, from the JSON files in [`results/`](results).

Not verified:
- The GitHub Actions workflow has not run: the repository has not been pushed.
- Numbers come from one laptop VM where load generator, broker, database and services share 4 vCPUs. They compare the two designs under identical conditions; they are not capacity figures.
- No multi-broker Kafka, no network partitions, no Postgres failover.

## Layout

```
before/            synchronous chain (one image, SERVICE=order|payment|fulfilment|notification)
after/lib/         outbox, relay, inbox, consumer (retry/DLQ), lag monitor, admission control, replay
after/services/    the four services as event handlers
after/cli/         replay CLI
after/test/        unit + integration tests
common/            telemetry (OTel), metrics, tiny HTTP server, fault switch
tools/             load generator, fault injector, scenario runner, smoke test, results summary
observability/     Prometheus config, Grafana provisioning + dashboard JSON
results/           raw JSON from every measured run + summary.md
```

MIT licensed.
