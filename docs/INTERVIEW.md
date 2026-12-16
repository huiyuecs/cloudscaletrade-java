# CloudScaleTrade interview walkthrough

## Thirty-second introduction

CloudScaleTrade is an event-driven paper trading platform. A React client submits orders to a Spring Boot API, which commits the order and an outbox event in one PostgreSQL transaction. Kafka consumers validate, execute and settle orders. The engineering focus is preserving financial invariants under duplicate delivery, concurrent requests and partial failure.

For a Software Infrastructure interview, lead with the reliability drill: the API stays available while processing is deliberately paused, metrics identify the backlog, correlated logs explain the cause, and database checks prove recovery.

## Code to explain

- `OrderService`: request idempotency and atomic order/outbox writes.
- `EventStore` / `OutboxRelay`: versioned event envelopes, account partition keys and acknowledged publication.
- `OrderConsumers` / `TradingPipeline`: separate consumer groups, transactional inbox, transition guards, reservation and settlement.
- `ConsumerDrill` / `ConsumerDrillController`: opt-in ADMIN/CSRF controls, persisted operator intent, pause acknowledgement and committed-offset lag.
- `ConsistencyVerifier`: account-locked reconciliation of trades, ledger, balances, positions and reservations.
- `OrderLifecycle` / `RecoveryWatchdog`: audited replay, compensation and stalled-order quarantine.
- `monitoring/`: Grafana dashboard, Prometheus scrape configuration and tested backlog alert.
- `TradingIntegrationTest`: real Kafka/PostgreSQL, actual HTTP requests and the repeatable Python drill.

## Reliability demonstration

Follow [CONSUMER_DRILL.md](CONSUMER_DRILL.md). Public metrics/logs are explicitly simulated. Real evidence is produced by disposable local containers and GitHub Actions, not a production deployment.

Explain the sequence: pause validation; accept three durable orders; observe lag and order age without inventing HTTP errors; use control audit and order_id logs to identify stalled consumption; resume; verify one trade and ledger entry per settled order, cash/position agreement and released reservations.

## Questions and tradeoffs

**Why an outbox?** Independent PostgreSQL and Kafka writes have a crash window. The outbox commits with business state. A crash after sending but before marking publication can still duplicate an event, so consumers must deduplicate.

**Is this exactly once?** Delivery is at-least-once. Transactional inbox, business-state guards and unique constraints produce one business effect in the tested duplicate-delivery cases. This is not a promise of Kafka end-to-end exactly-once semantics.

**Why account locks when Kafka is partitioned by account?** HTTP submission, cancellation, recovery and different topics can concurrently access the same account. All money-changing paths lock account then order; reservations prevent overspending and overselling.

**Why keep Redis out of financial decisions?** Cache values can be stale or unavailable. Redis only caches display quotes and falls back to PostgreSQL. Balances and captured execution prices use the database.

**Why not refund a failed executed order?** The trade exists and still requires settlement. Releasing its reservation could let the same money be spent again. Compensation is restricted to unexecuted failures.

**Can this scale indefinitely?** No. The relay uses one advisory-lock leader and serial publication; hot accounts contend on row locks. Cross-account capacity needs measurement. CDC or sharded relays are future options with additional ordering tradeoffs.

**Is it microservices?** It is a modular Spring Boot monolith with distinct Kafka consumer groups. Stopping the app would also stop the API, which is why the drill pauses only the validation listener. The drill control is local to one app instance.

**What does a healthy dashboard mean?** Broker lag, pending-order age and HTTP errors describe different failure boundaries. Low outbox backlog with high consumer lag points downstream of publication. A missing Kafka metric is unavailable, not zero. Low HTTP errors alone do not prove timely settlement.

## Evidence and scope

The consumer drill adds actual HTTP acceptance while paused, measured broker lag, resumed settlement, financial reconciliation, duplicate handling, balance-corruption detection and control authorization checks. Historical execution reports are under `reports/`; check GitHub Actions for the current remote run. Local controlled drills and benchmark numbers are not production incidents, real market results, fleet-scale capacity or an SLA.
