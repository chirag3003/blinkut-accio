# Flow 09 — Deployment and infrastructure

[All flows](README.md) · **Design finalized** · Built in part and rehearsed locally; not yet proven on the deployment

An operator deploys a CI-verified Git revision to a single EC2 host.
Production builds run on that host. Each successful release retains the
images and configuration needed to roll back the application without
reverting committed orders.

**Status:** the Swarm stack, Caddy, secrets, `make bootstrap`, backup and restore
are built and rehearsed locally, not yet proven on EC2. **Automatic deployment
(§9.11's operator command and its smoke tests) and release rollback (§9.10) were
not built**, so read those parts as design only. You release with `make
bootstrap`: see the [runbook](../runbook.md).

## 9.1–9.2 Topology and repository layout

Use single-node Docker Swarm. Multiple HTTP replicas allow process recovery
and rolling updates, but the host is a single point of failure. Run [Locust](10-load-testing-and-evaluation.md) on a
different machine. Choose instance size, region and storage capacity at
deployment time; do not hardcode them into the application.

```mermaid
flowchart LR
    Client -->|HTTPS| Caddy
    subgraph EC2[Single EC2 host / one Swarm stack]
        Caddy --> Gateway
        Gateway --> Catalog
        Gateway --> Inventory
        Gateway --> Checkout
        Checkout --> Inventory
        Checkout -->|Mock callbacks| Gateway
        Gateway --> PostgreSQL
        Gateway --> Redis
        Catalog --> PostgreSQL
        Catalog --> Redis
        Inventory --> PostgreSQL
        Inventory --> Redis
        Checkout --> PostgreSQL
        Notification --> PostgreSQL
        Catalog <--> RabbitMQ
        Inventory <--> RabbitMQ
        Checkout <--> RabbitMQ
        RabbitMQ --> Notification
        Collector[OpenTelemetry Collector]
    end
    Collector -->|OTLP over TLS| Cloud[SigNoz Cloud]
```

Keep [local Compose](../../compose.yaml) for development dependencies.
Use one production stack, the shared [Dockerfile](../../Dockerfile) and
[Makefile](../../Makefile) entry points. Production layout:

```text
.github/workflows/ci.yaml
deploy/
├── stack.yaml
├── .env.example
├── proxy/Caddyfile
├── observability/
│   ├── collector.yaml
│   ├── dashboards/
│   └── alerts/
└── scripts/
    ├── bootstrap.sh
    ├── deploy.sh
    ├── rollback.sh
    ├── backup.sh
    ├── restore.sh
    └── smoke-test.sh
```

## 9.3 Public ingress

Publish only Caddy's TCP ports 80 and 443 in host mode. Point the public
hostname at the host, persist certificate state, redirect HTTP to HTTPS
and proxy to `gateway:8080`. Do not publish application, database, broker,
management or telemetry ports. Keep readiness and internal routes private.

Caddy sets forwarded headers from the actual peer. Configure Gateway
`TRUSTED_PROXIES` for the dedicated edge subnet only. Verify that two
clients have independent IP budgets and a spoofed `X-Forwarded-For` cannot
override the observed source. Preserve correlation headers, the exact
webhook body and `X-Signature` through both proxies. Apply admission policy
in [Gateway and Inventory](07-gateway-and-resilience.md).

## 9.4 Images and release identity

Build locally on EC2 from a clean checkout of the requested commit. Resolve
the full Git SHA, record it, and use its unique 12-character abbreviation
as `IMAGE_TAG`. Never overwrite a retained tag with a different revision.
Build `blinkut-{gateway,inventory,checkout,catalog,notification}` with the
shared `SERVICE` build argument and `blinkut-tools` from the same revision.
The tools image needs `migrate`, `seed`, `restock`, `update-product` and
the service migration directories at the paths [migrate](../../cmd/migrate/main.go)
expects. Do not bake environment files, credentials or signing keys into images.

Verify the local image IDs before rollout and disable registry resolution
for local application images. Keep the current and two preceding successful
releases, including their configuration and secret references. Clean up
only unreferenced artifacts after successful verification. No application
registry or production Go installation is required.

## 9.5 Replicas and resource budgets

| Service | Initial replicas | PostgreSQL pool cap per replica | Update order |
| --- | ---: | ---: | --- |
| Gateway | 2 | 10 | Start-first |
| Inventory | 2 | 50 | Start-first |
| Checkout | 2 | 35 | Start-first |
| Catalog | 2 | 20 | Start-first |
| Notification | 1 | 10 | Stop-first |
| Caddy, PostgreSQL, Redis, RabbitMQ, Collector | 1 each | — | Stop-first |

Expose `<SERVICE>_REPLICAS`, CPU and memory reservations and memory limits
through deployment configuration. Set CPU limits for Notification, RabbitMQ
and the Collector. Allow HTTP services and PostgreSQL to use spare CPU.
Keep PostgreSQL memory settings, Redis `maxmemory`, RabbitMQ alarms and
Collector buffering below their container limits. Reserve host and rollout
headroom. Swarm reservations must fit during temporary overlap.

The [current application pool caps](../../README.md#configuration) total
**240** at steady state and **290** with one extra Inventory task. The local
PostgreSQL default of 300 is not proof that the deployment fits. Preflight
the peak pool budget plus dedicated connections, monitoring, administrative
work and reserved slots against the actual server limit. If insufficient,
stop before rollout and adjust pool caps or database capacity. Do not
overlap updates of different services.

## 9.6 Networks and discovery

| Overlay | Members |
| --- | --- |
| Edge | Caddy, Gateway |
| Application | Gateway, Inventory, Checkout, Catalog, Notification, Collector |
| Data | Gateway, Inventory, Checkout, Catalog, Notification, PostgreSQL, Redis, RabbitMQ, Collector and authorized administrative jobs |

Use Swarm DNS and default VIP connection-level balancing. Allow Caddy
outbound access for certificate management and the Collector outbound TLS
to SigNoz Cloud. Keep service authentication and database permissions:
membership in an overlay is not authorization.

| Configuration | Internal destination |
| --- | --- |
| `GATEWAY_URL`, `JWKS_URL` | `http://gateway:8080`, `http://gateway:8080/.well-known/jwks.json` |
| `INVENTORY_URL`, `CHECKOUT_URL`, `CATALOG_URL` | `http://inventory:8081`, `http://checkout:8082`, `http://catalog:8083` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4318` |
| Data hosts | `postgres:5432`, `redis:6379`, `rabbitmq:5672` |

Set the appropriate container `HTTP_ADDR` so internal listeners are
reachable on the overlay rather than only on loopback.

## 9.7 Configuration and secrets

- Use environment variables for non-sensitive settings: domain, service
  destinations, feature flags, timeouts, limits, replicas and resource budgets.
  Load deployment variables explicitly before rendering the stack. Keep the
  production example free of secret values.
- Use versioned Docker Configs for Caddy and Collector configuration. Use
  versioned Swarm secrets for credential-bearing connection URLs, JWT signing
  key, OTP and payment secrets, caller-specific internal secrets and SigNoz
  ingestion credentials. Grant each service and job only what it needs.
- Extend the [shared configuration loader](../../internal/config/config.go)
  and operator commands to support direct local values or `<NAME>_FILE`
  pointing into `/run/secrets/`. Preserve `JWT_SIGNING_KEY_FILE` support.
  Reject conflicting inputs and missing, empty or unreadable required
  secrets without printing their contents. Test this for non-root images.
- For evaluation, enable `EVAL_ENABLED` and provision the prescribed payment
  secret from the [brief](../brief.md#test-hooks). Keep it out of release
  metadata. Preserve [Flow 01](01-authentication.md) key overlap on rotation.

## 9.8 Storage, backup and recovery

Provision external named volumes on persistent EBS-backed storage once.
Verify their presence and expected identity before subsequent releases.
Never silently replace a missing production volume with an empty one.

| Volume | Contents |
| --- | --- |
| `blinkut-postgres-data` | PostgreSQL 18 data under `/var/lib/postgresql` |
| `blinkut-rabbitmq-data` | Broker state, queues and streams under `/var/lib/rabbitmq`; preserve the node name |
| `blinkut-caddy-data`, `blinkut-caddy-config` | Certificates, keys and runtime configuration |
| `blinkut-otel-offsets` | Persistent file reader checkpoints |

Go services are stateless. Disable Redis snapshots and AOF as in local
Compose. After state loss rebuild revocations before accepting protected
traffic, recover the GEO index and caches, and let waiting buyers rejoin.
Existing holds remain in PostgreSQL. For missing broker history use
[Flow 06 recovery](06-rabbitmq-outbox-and-notifications.md#612-recovery-after-stream-history-expires)
and reconcile gaps; a database dump is not a broker backup.

Before each production deployment or standalone migration on an initialized
database, create a PostgreSQL custom-format `pg_dump` covering all schemas.
Verify the archive, keep it in a restricted directory and make an encrypted
off-host copy. Abort if backup or verification fails. Retain the latest five
successful backups; prune only after a new backup succeeds.

`make backup` triggers the same procedure. `make restore BACKUP=<archive>`
is an explicit operator action using `pg_restore`. Quiesce writers, restore
to an isolated database first and verify roles, migration histories, stock
invariants, pending payments and event checkpoints before resuming traffic.
Reconcile external effects since the backup. A restore loses later database
writes; never perform it as part of application rollback.

## 9.9 Migrations and initialization

Use a one-off tools job, serialized by the deployment lock. Wait for
PostgreSQL, run pending Goose migrations for `auth`, `inventory`, `checkout`,
`catalog` and `notification` with independent histories, capture job logs and
require successful completion. Keep the previous application running on
failure. Inspect all histories before retrying; earlier schemas may already
have committed. Never run migrations concurrently from application replicas.

Use expand and contract for incompatible changes. Add compatible fields,
deploy dual writers, retire old writers, backfill in resumable batches and
verify consistency. Switch reads while preserving rollback compatibility.
Remove old fields only after every supported release no longer needs them.
Never edit applied migrations. Bound lock waits and prefer concurrent index
creation on busy tables. No automatic down migrations.

`make bootstrap` provisions volumes, networks and dependencies for a fresh
environment, applies migrations, then runs [seed](../../cmd/seed/main.go)
before starting application services. Defaults: 500 stores, 10 localities,
5 categories, 20 products and 50,000 opening units. Check that product and
stock projections catch up before declaring readiness.

Ordinary releases do not seed. Run `make prod-seed` explicitly to fill missing
rows, `make prod-restock` to add stock or `make prod-update-product` to
change metadata and pricing. These are separate from `POST /api/eval/setup`.

## 9.10 Health, restart and rollout

### Health checks

Use dependency-free `GET /healthz` for Swarm HTTP liveness. Add private
`GET /readyz` with bounded checks, `200` when ready and `503` when essential
requirements are unmet. Return component status without secrets. Check
each new task directly; one healthy response through a VIP can hide a failed
replica. Swarm liveness alone does not gate traffic on application readiness.

| Service | Deployment readiness |
| --- | --- |
| Gateway | Configuration, signing keys and required authentication dependencies usable |
| Inventory | PostgreSQL reachable and required pricing projection initialized |
| Checkout | PostgreSQL reachable and payment processing initialized |
| Catalog | Usable catalog data from its database or eligible cached data |
| Notification | Worker loops initialized; verify process and consumer metrics without adding HTTP |

Report partial outages separately. Preserve [Flow 07 degradation](07-gateway-and-resilience.md)
instead of restarting healthy processes because a remote dependency failed.

### Restart and rolling updates

Long-running services use `condition: any` with unlimited attempts, delayed
5 s except PostgreSQL and RabbitMQ at 10 s. One-off administration jobs use
`condition: none`; require operator review before retrying. Monitor unexpected
restart loops separately from planned replacements (initial warning: more
than three restarts per replica in five minutes).

Use the update orders in §9.5. Update one application service at a time and
one task per batch, with 10 s between batches, 30 s monitoring, zero tolerated
failure ratio and `failure_action: pause`. Allow existing handlers and workers
to drain before forced termination. Start-first permits overlap but does not
guarantee readiness. Deployment automation must bound the wait for service
convergence and verify the new tasks before moving to the next service.
Do not rely on one whole-stack update to serialize different services.

Skip unchanged infrastructure. Stop-first avoids duplicate workers reading
the same checkpoints, host-port conflicts and concurrent owners of a data
directory. Replacing a singleton can interrupt that component.

### Release rollback

Persist `current`, `previous` and per-SHA release directories under
`/opt/blinkut/releases/`, outside containers. Keep the rendered non-secret
stack, versioned config, image tags and IDs, full SHA, timestamp, referenced
secret/config versions and verification status. Advance the stable pointer
only after successful smoke tests.

| Failure | Action |
| --- | --- |
| Build, preflight, backup or migration | Abort before updating application services; inspect partial migration state. |
| Update failure, readiness timeout or failed smoke test | Pause rollout. Restore all changed application services to the previous verified release and configuration, then verify recovery. |
| No verified predecessor or rollback failure | Stop and request operator intervention. Never loop automatically. |

Allow one automatic rollback attempt. Support `make rollback` and
`make rollback VERSION=<retained-sha>` manually. Never automatically
downgrade data services, reverse schema migrations or restore a database.

## 9.11 CI and operator-triggered deployment

GitHub Actions runs `make lint`, `make test` (including the Docker end-to-end
suite) and `make build` on pushes and pull requests. Keep `make drill` an
explicit resilience exercise. GitHub does not need EC2 deployment access.

On EC2 the operator runs `make deploy VERSION=<verified-git-sha>`:

1. Acquire the deployment lock. Fetch the specified revision, verify its
   identity and CI result, and build the versioned images.
2. Validate rendered configuration, secrets, volumes and peak resources.
3. Verify the backup and run the one-off migration job.
4. Update services sequentially, checking health and convergence. Verify
   public HTTPS, Gateway routing, authentication and catalog browsing.
   Use isolated fixtures for any write-path checks.
5. Mark the release successful and prune obsolete releases, or follow the
   rollback policy. Always record the result and release the lock.

## Acceptance checks

| Scenario | Expected evidence |
| --- | --- |
| Bootstrap followed by an ordinary release | Initial projections ready; no reseed, duplicate stock or reset orders |
| Concurrent deploy, missing volume, failed backup or insufficient overlap budget | No application rollout; actionable failure |
| New replica alive but not ready | Deployment fails verification even if the old replica still responds |
| Failed smoke test after partial rollout | Changed services return to the previous release; new orders survive |
| Container replacements and host reboot | Durable state survives; Redis recovery fails closed until revocations are trusted |
| Restore rehearsal | Off-host archive restores into an isolated database; reconciliation checks recorded |
| Public ingress | Valid TLS, expected client IP handling and signed callback delivery; private endpoints unreachable externally |
