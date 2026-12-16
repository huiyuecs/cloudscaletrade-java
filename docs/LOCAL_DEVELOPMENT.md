# Local development

See the [main README](../README.md) for the maintained setup, architecture, interface gallery and verification evidence. See the [consumer drill runbook](CONSUMER_DRILL.md) for the opt-in reliability exercise.

## Dependencies and development servers

Run `docker compose up -d --wait` for PostgreSQL, Redis and Kafka. If the app container is running, stop it with `docker compose stop app` before running the Java service on the same port.

Run `mvn spring-boot:run` with Java 17. In another terminal, run `npm ci` then `npm run dev` inside `frontend/`. Vite listens at http://localhost:5173 and proxies API requests to port 8080. Run `npm run build` before Maven packaging so the static frontend is included. Docker performs both builds automatically.

Create a local paper account through the UI; no shared administrator or default password is provided. New accounts start with $100,000 simulated funds. Quotes are fixed: AAPL $200, MSFT $400, NVDA $150. The application never reaches a real exchange.

## Configuration

- `DB_URL`, `DB_USER`, `DB_PASSWORD`: PostgreSQL connection.
- `KAFKA_BOOTSTRAP_SERVERS`: broker addresses.
- `REDIS_HOST`, `REDIS_PORT`: display quote cache.
- `JWT_SECRET`: at least 32 bytes. An unset secret generates a temporary signing key; restart requires signing in again.
- `SECURE_COOKIES=true`: enable when serving through HTTPS.
- `STALLED_AFTER_SECONDS`: defaults to 300.
- `PORT`: defaults to 8080.
- `CONSUMER_DRILL_ENABLED`: defaults to false; opt in through `compose.drill.yml` for a local single-instance exercise.

Use `docker compose --profile app --profile monitoring stop` after a demo to release memory while preserving data. Do not remove database volumes unless their data is intentionally disposable. Kafka is a single-broker, nonpersistent demo configuration, not production durability.

## Testing and limits

Run `mvn verify` with Docker running. Tests fail rather than silently skip when containers are unavailable. Run `npm run test:demo` and both frontend builds for frontend changes. Scripts under `scripts/` perform HTTP smoke, bounded consumer drills, dependency outage drills and local benchmarks.

Database transactions, transactional outbox, inbox deduplication and account row locks protect the covered financial transitions. Redis is never authoritative for money decisions. Delivery remains at-least-once. Failed executed orders must resume settlement; they cannot be refunded through compensation.

The modular monolith does not implement real brokerage, partial fills, live prices, cross-region failover, email verification or production identity lifecycle management. Historical benchmark results are local experiments, not production capacity or an SLA.
