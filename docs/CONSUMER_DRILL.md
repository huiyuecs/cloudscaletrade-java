# Consumer pause and recovery drill

This is a controlled local reliability exercise, not a production incident. The public [Reliability Lab](https://cloudscaletrade-elena-demo.goforreal-1179.chatgpt.site/) is an explicitly labeled browser simulation. It does not control the local Kafka broker. Select **Reliability lab** in the sidebar.

## What this demonstrates

The HTTP API accepts orders into PostgreSQL while the `order-validation` Kafka listener is paused. Polling and heartbeats continue, so this is a processing pause rather than killing the application or triggering a consumer rebalance. Execution, settlement and the outbox relay remain running. After resuming, committed-offset lag drains and the dedicated test account reconciles.

The implementation is a modular monolith. Controls operate on one app instance; they are not a distributed consumer-group administration API. Controls are disabled by default, require an ADMIN session and CSRF token, and require a reason. Each intent is persisted in `consumer_drill_audit`; the API separately reports pause requested and pause acknowledged. Runtime pause state resets on application restart; audit history remains. Use this overlay only for a local single-instance drill.

## Start the real local environment

Prerequisites: Docker Compose, Python 3. Docker builds Java 17 and the frontend. No model API or paid service is needed.

```bash
docker compose -f compose.yml -f compose.drill.yml --profile app --profile monitoring up -d --build
```

Open the application at http://localhost:8080 and register an operator account. Grant its role explicitly, then sign out and sign back in:

```bash
python3 scripts/promote_admin.py your-registered-email@example.test
```

The **Reliability lab** tab now exposes real controls. With the overlay omitted, the control endpoints do not exist. Prometheus is at http://localhost:9090 and Grafana at http://localhost:3000/d/cloudscaletrade. All Compose ports bind to loopback.

## Five-minute interview walkthrough

1. Start with an idle pipeline and a fresh paper account. Show successful requests and normal settlement.
2. Press **Pause consumer** and wait until **Paused** is acknowledged. The API and other listeners continue running.
3. Press **Queue 3 test orders**. Explain that `202 Accepted` confirms durable acceptance, not final settlement. Orders remain Submitted. Observe lag and order age increasing. A pause does not inherently produce HTTP errors or dead letters.
4. Inspect the persisted control audit and correlated application logs. A low outbox backlog with increasing validation-group lag identifies consumption as the bottleneck, rather than publication.
5. Press **Resume consumer**. Watch lag drain and orders settle. Press **Verify consistency** after processing completes. Keep the pause well below the 300-second watchdog deadline.

The UI verification is a snapshot, not a continuous guarantee. Queueing uses the signed-in operator's paper account; its pre-existing failed/rejected/cancelled orders intentionally prevent the strict `allOrdersSettled` check from passing. For an isolated, repeatable reconciliation scope, use the script below: it creates a fresh test account automatically.

## Run the automated HTTP drill

Set `CST_EMAIL` and `CST_PASSWORD` in your shell to the local administrator credentials. Do not commit them. The script uses cookie authentication and CSRF, creates a dedicated trader account, holds the pause for 35 seconds, always attempts resume in `finally`, verifies settlement and retries identical idempotency keys.

```bash
python3 scripts/consumer_drill.py --hold-seconds 35
```

The script refuses to take over an already paused consumer. Allowed hold duration is 5–90 seconds; it cannot protect against process termination or machine shutdown. If interrupted, inspect the pause state and explicitly resume from the admin UI. On failure, inspect logs and order state before retrying. It leaves test data in the local database for inspection.

Evidence is saved to `reports/consumer-drill-http.json`. The three dedicated orders must settle, each with exactly one trade and one TRADE ledger entry. The verifier also checks:

- No trades or ledger entries belonging to unsettled orders.
- Trade quantity/price match the order; ledger cash/share deltas match the trade.
- Account cash equals the sum of ledger deltas.
- Position quantities match ledger share deltas.
- No cash or shares remain reserved.

Checks acquire the account lock used by settlement. Run verification after submitting has stopped and settlement has completed. An empty account can be consistent but does not demonstrate recovery; the drill additionally requires three submitted and settled orders. Duplicate-event and corrupted-balance regression tests are included. This is application-level deduplication over at-least-once delivery, not Kafka exactly-once semantics.

## Metrics and actionable alert

Grafana includes committed-offset validation lag, pause acknowledgement, pending orders, oldest pending age, settlement throughput/p95, HTTP 5xx, failed orders, dead letters and outbox signals. Metrics are measured from Kafka, PostgreSQL and Micrometer in the live stack. Missing broker samples produce NaN/unavailable, not a false zero. A sample becomes unavailable after 15 seconds. The lag gauge is refreshed every three seconds; Prometheus scrapes every ten seconds and evaluates rules every five seconds.

`ValidationConsumerBacklog` requires **lag > 0 AND oldest pending order > 15 seconds**, sustained for 10 seconds. It clears after the backlog drains. The UI's immediate warning badge is not the Prometheus alert state. The rule is a local demonstration threshold, not a production SLO. No Alertmanager/email/paging destination is configured.

The dashboard uses service-wide pending-order metrics. Other test accounts may still have pending orders even when the drill account has fully reconciled; committed lag and per-account financial checks have different scopes.

```bash
docker run --rm --entrypoint /bin/promtool \
  --mount "type=bind,source=$PWD/monitoring,target=/etc/prometheus,readonly" \
  prom/prometheus:v3.7.3 test rules /etc/prometheus/alerts.test.yml
```

## Logs and diagnosis

```bash
docker compose logs --since 5m app
# Filter by an order ID from the script's report:
docker compose logs --since 5m app | rg 'YOUR-ORDER-UUID|consumer_control|consumer_lag_unavailable'
```

`consumer_control` records actor, action and reason. `order_processed` includes stage, order_id and event_id only after its transaction commits. Paused processing should produce an absence of validation completion for new orders, not a fabricated error. `consumer_lag_unavailable` means broker-side telemetry failed: investigate broker connectivity before interpreting the dashboard.

If lag rises with no pause acknowledgement, inspect consumer failures/retries, broker connectivity and the DLT. If lag stays zero but orders remain pending, inspect later pipeline stages, outbox delivery and watchdog failures. Orders older than the watchdog deadline can become FAILED and require existing audited replay/compensation procedures; resume alone does not undo that decision.

## Reproduce verification

```bash
cd frontend
npm ci
npm run test:demo
npm run build
cd ..
mvn -B test
```

The Java suite starts real disposable Kafka/PostgreSQL containers with Testcontainers, exercises actual authenticated HTTP controls, validates forbidden/CSRF/invalid requests, observes backlog then recovery, checks duplicates and balance-corruption detection, and runs the Python HTTP drill. The same suite runs in GitHub Actions. Captured reports and log excerpts live under `reports/consumer-drill-*`; they are historical evidence, not current service health.

A controlled root cause record: validation was deliberately paused; the API continued accepting durable orders; broker lag and order age exposed the delay; the operator resumed consumption; financial invariants passed. Prevention consists of backlog/age alerting, correlated logs, explicit pause acknowledgement and the automated recovery regression.

## Stop after the walkthrough

```bash
docker compose -f compose.yml -f compose.drill.yml --profile app --profile monitoring stop
```

This stops this Compose project's containers and preserves database volumes. Keep heavy local services stopped outside demonstrations.

## Cloud dashboard URL

Docker accepts the optional build argument `VITE_GRAFANA_URL`. The shared cloud deployment uses `/grafana/d/cloudscaletrade` behind the same authenticated HTTPS viewer endpoint. Without that argument, local builds keep the Compose Grafana address. Do not point a public cloud UI at the viewer computer's localhost.
