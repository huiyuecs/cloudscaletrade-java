# Temporary AWS interview deployment

The real Java service, PostgreSQL, Kafka, Redis, Prometheus and Grafana run in the `cloudscaletrade` namespace of the shared two-node EKS interview cluster. The control plane repository owns its CloudFormation infrastructure, protected CloudFront access, manifests and cloud-resident TTL cleanup. The original browser-only public demo stays independent.

Open `https://dg1v9riben04i.cloudfront.net/`, use the temporary viewer login, then sign in to the application with the interview operator account. Local credentials are in the control plane's ignored `.local/cloud/INTERVIEW_ACCESS.txt`; no passwords are committed. The viewer gate also protects `/grafana/`. Grafana is read-only and uses the real internal Prometheus data source.

## Verified recovery

The HTTPS drill paused the real validation listener, accepted three AAPL orders into PostgreSQL, observed committed-offset lag of three, resumed in `finally`, waited for all three settlements and lag zero, replayed identical idempotency keys, and passed all eleven cash/position/trade/ledger/reservation checks. Prometheus recorded `ValidationConsumerBacklog` as firing during the pause. These are measured backend results; prices and trading funds remain simulated.

[Sanitized acceptance report](../reports/cloud-consumer-drill.json)

![Real EKS Reliability Lab, captured from the deployed website](../reports/cloud-reliability-lab.jpg)

For another bounded run, with the two repositories adjacent and the original private deployment state present:

```bash
python3 scripts/cloud_consumer_drill.py --deployment-state ../forge-control-plane/.local/cloud
```

The initial operator preparation additionally uses `--prepare-operator`; it registers a dedicated interview account and promotes that fixed account through the explicit cloud kubeconfig. No database password is placed on the command line. Do not run automated and manual drills concurrently.

For processing logs in this cloud deployment, use:

```bash
kubectl --kubeconfig ../forge-control-plane/.local/cloud/kubeconfig \
  -n cloudscaletrade logs deployment/trading-app --since=5m
```

The UI's Docker Compose log command remains the local deployment example. In EKS, correlate the same `order_id` and `consumer_control` records with the command above. The persisted control audit is also visible in Reliability Lab.

## Lifetime and limits

Automatic cleanup starts **December 18, 2026 at 04:55 UTC**, or **December 17 at 10:55 PM America/Chicago**, without requiring the Mac to remain online. Cleanup is best effort and must be checked for completion. The deployment shares a gross USD 100 spending envelope, fixed maximum two workers, no NAT Gateway and no application load balancer. AWS Budgets is an alerting mechanism rather than an instantaneous hard stop.

Local-path database/Kafka storage is disposable node-local lab storage. The single Kafka broker and one application replica do not demonstrate multi-broker availability or storage failover. Monitoring retains two hours of data in bounded ephemeral storage. Export interview evidence before expiry. The cloud edge supplies viewer HTTPS; origin transport is HTTP, restricted to CloudFront origin-facing addresses and a deployment-specific origin header. Production requires encrypted origin transport and managed user identity.
