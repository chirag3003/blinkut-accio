# Operator runbook

[Project overview](../README.md) · [Feature flows](flows/README.md) · [Evaluation brief](brief.md)

A one-time deployment for evaluation on one AWS EC2 `m7i-flex.large`
(2 vCPU, 8 GB, Ubuntu 24.04). Do the sections in order and replace everything
written `<like-this>`. **Host** commands run in the clone on the instance.

Automatic deployment and automatic rollback were not built. You release by
running `make bootstrap`.

## 1. Provide

- [ ] The EC2 instance, with enough disk for images and data.
- [ ] An Elastic IP attached to it.
- [ ] A domain with one `A` record for `<domain>` pointing at that IP, and **no
      `AAAA` record** (over IPv6 all clients would share one rate limit).
- [ ] A security group allowing TCP 22 from your own IP, and 80 and 443 from
      anywhere. Nothing else: never open the Swarm ports (2377, 7946, 4789).
- [ ] A second machine to generate load.
- [ ] A SigNoz Cloud account. The brief requires monitoring (M7), although
      purchases work without it.
- [ ] Optional: an S3-compatible bucket for backups.

## 2. Prepare the host

```sh
sudo fallocate -l 4G /swapfile && sudo chmod 600 /swapfile
sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

sudo apt-get update && sudo apt-get install -y git make jq openssl
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker "$USER"      # log out and in again

docker swarm init
sudo install -d -o "$USER" -g "$(id -gn)" -m 750 /opt/blinkut
git clone <repository-url> ~/blinkut && cd ~/blinkut   # main, with a green CI run
```

## 3. Settings

`deploy/.env` (ignored by Git, read as shell) holds the settings for this
instance. Every other setting keeps its default;
[deploy/.env.example](../deploy/.env.example) describes them all. The root
`.env.example` is for local development only.

```sh
cat > deploy/.env <<'EOF'
DOMAIN=<domain>
EVAL_ENABLED=true
MOCK_OTP_ENABLED=true
MOCK_PAYMENT_PROFILE=success
CADDY_CPU_RESERVATION=0.05 NOTIFICATION_CPU_RESERVATION=0.05
GATEWAY_CPU_RESERVATION=0.1 CHECKOUT_CPU_RESERVATION=0.1 CATALOG_CPU_RESERVATION=0.1
INVENTORY_CPU_RESERVATION=0.15 RABBITMQ_CPU_RESERVATION=0.15
POSTGRES_CPU_RESERVATION=0.3 REDIS_CPU_RESERVATION=0.1
EOF
chmod 600 deploy/.env
```

- The default reservations do not fit 2 vCPUs. These were **calculated to fit,
  not measured** on this instance.
- `MOCK_PAYMENT_PROFILE=mixed`, the default, **declines about 10% of payments on
  purpose**. Use `success` while evaluators test.
- `EVAL_ENABLED=true` opens `/api/eval/setup`. `MOCK_OTP_ENABLED=true` accepts
  the mock code for **any** phone number. Both are for this evaluation only.

## 4. Secrets

Ten files in `/opt/blinkut/secrets`, readable by you alone. This keeps any file
that already exists.

```sh
(
  umask 077
  mkdir -p /opt/blinkut/secrets && cd /opt/blinkut/secrets
  for name in postgres_password redis_password rabbitmq_password otp_hmac_secret \
    internal_secret_gateway internal_secret_inventory \
    internal_secret_checkout internal_secret_catalog; do
    [ -e "$name" ] || openssl rand -hex 32 > "$name"
  done
  [ -e jwt_signing_key ] || openssl genpkey -algorithm RSA \
    -pkeyopt rsa_keygen_bits:2048 -out jwt_signing_key
  printf '%s' 'whsec_aiopen_r2_test' > payment_webhook_secret
  chmod 600 ./*
)
```

The webhook secret is the one the [brief](brief.md#test-hooks) prescribes.
Bootstrap makes the three `*_monitor_password` files itself. Do not change the
PostgreSQL or RabbitMQ password files after bootstrap.

## 5. Bootstrap

```sh
make bootstrap
```

It builds, migrates, seeds once, starts every service and the HTTPS proxy last.
The last line says `release <tag> is running`. Check from your own machine:

```sh
curl -i https://<domain>/                   # 200: the start page; /docs has the API
curl -i https://<domain>/healthz            # 200
curl -i https://<domain>/healthz/catalog    # 200
curl -i https://<domain>/readyz             # 404: private
curl -s https://<domain>/api/categories     # a list
nc -zv -w 5 <elastic-ip> 2377               # must fail
```

**Update:** `git pull && make bootstrap`. It migrates, then updates one service
at a time, without reseeding. There is no rollback command.

**When it fails:** read the `ERROR:` line, fix it and run `make bootstrap` again.

| Symptom | Look at |
| --- | --- |
| A secret is missing or readable by others | Section 4 |
| Uncommitted or untracked files | `git status` |
| Reserves more CPUs than the host has | The block in section 3 |
| A service did not converge or timed out | `docker service ps --no-trunc blinkut_<service>`, `docker service logs blinkut_<service>` |
| A job failed | The log it names in `/opt/blinkut/logs/`, before rerunning |
| Certificate error | The `A` record, no `AAAA`, ports 80 and 443, `docker service logs blinkut_caddy` |

## 6. Monitoring

Required for M7. Purchases work without it.

Send telemetry to SigNoz Cloud:

```sh
echo 'SIGNOZ_ENDPOINT=https://ingest.<region>.signoz.cloud:443' >> deploy/.env
(umask 077; cat > /opt/blinkut/secrets/signoz_ingestion_key)  # paste, Enter, Ctrl-D
make bootstrap                                                # restarts the app services
```

Then load the dashboards and alerts with `make signoz-load`, and connect your AI
client over MCP: both in
[deploy/observability/README.md](../deploy/observability/README.md).

Only a sample of ordinary traces and logs is sent: 10% of checkouts and 5% of the
rest. To find one purchase in SigNoz, add this to `deploy/.env`, run
`make bootstrap`, and remove it again before a load run:

```sh
COLLECTOR_SAMPLE_CHECKOUT=100
COLLECTOR_SAMPLE_ORDINARY=100
```

After loading, open every dashboard and check every alert rule's query,
threshold and recipient. Panels for things that have not happened yet are empty.
No real alert email from SigNoz Cloud has been tested, so see one arrive before
you rely on it.

## 7. Load runs

Run these from **another machine**, never the host. Settings, scenarios, exit
codes and reports are in [tests/load/README.md](../tests/load/README.md). It
needs git, make, jq, [uv](https://docs.astral.sh/uv/) and SSH to the host
without a prompt.

```sh
git clone <repository-url> blinkut && cd blinkut && git checkout <deployed-sha>
export HOST=https://<domain> REVISION=<deployed-sha>
export AUDIT="sh -c 'ssh <user>@<domain> \"make -s -C blinkut prod-audit ARGS=\\\"\$*\\\"\"' audit"
```

Small first, one at a time:

```sh
make load SCENARIO=smoke PROFILE=small
make load SCENARIO=hot-sku PROFILE=small
make load SCENARIO=mixed PROFILE=small
```

Then, only if those pass, the standard ones, three times each:

```sh
make load SCENARIO=hot-sku PROFILE=standard FACTS=facts.json
make load SCENARIO=mixed PROFILE=standard FACTS=facts.json
```

`facts.json` records the instance, limits and payment profile
([format](../tests/load/README.md#what-only-you-know)). `smoke` needs the
`success` profile.

**After each run,** audit its pairs again. Print the arguments on the generator,
then run the audit on the host:

```sh
jq -r '.pairs[] | "-pair \(.store_id)/\(.product_id)"' tests/load/reports/<run-id>/fixture.json
make prod-audit ARGS="-pair <store>/<product>"      # host
```

Then [combine and publish](../tests/load/README.md#repeated-runs-and-publication)
into `docs/results/`, failed runs included, and read the result before committing.

## 8. Faults

On the **host**, while a load runs:

```sh
make fault-slow-inventory SECONDS=120   # then removes the delay
make fault-kill-consumer                # needs stock to be changing
```

[What they do](../tests/load/README.md#fault-exercises). Note the UTC time of
each: you compare the AI investigation with it. If the delay may be left behind,
run `make fault-slow-inventory SECONDS=1`.

## 9. Backup and restore (optional)

Set the `BACKUP_*` settings, the two store key files and the public key as
[deploy/.env.example](../deploy/.env.example) describes. Keep the private key
off the host.

```sh
make backup                                   # prints the backup's <name>
make restore BACKUP=<name>                    # into a new database; live is untouched
make restore-switch DATABASE=<restored-name>  # recovery only: loses later writes
```

Before a switch, scale `catalog`, `inventory`, `checkout`, `notification` and
`gateway` to 0 (`docker service scale blinkut_<service>=0`), then follow the
steps it prints.

## 10. Make the repository public

Scan the whole history first, in a fresh clone:

```sh
git clone --mirror <repository-url> scan.git
docker run --rm -v "$PWD/scan.git:/repo:ro" ghcr.io/gitleaks/gitleaks:v8.30.1 git --redact -v /repo
```

Recorded result: gitleaks over 108 commits of `main` found 8 hits, all made-up
values in test files. Check any hit beyond those. Revoke a real secret before
anything else. Also check that `docs/results/` holds no tokens or phone numbers.

## 11. Evidence checklist

Nothing below is proven until captured on the deployment. Load reports go in
`docs/results/<run-id>/`; the rest in `docs/results/deployment/<file>`. Note the
deployed SHA and UTC time, and remove tokens, phone numbers, keys and email
addresses.

For the manual items, get a test customer and buy once:

```sh
B=https://<domain>; J='Content-Type: application/json'
T=$(curl -s $B/api/eval/setup -H "$J" -d '{"store_id":"demo-s","product_id":"demo-p","stock":10,"users":1}' | jq -r '.users[0].token')
R=$(curl -s $B/api/cart/reserve -H "$J" -H "Authorization: Bearer $T" -H 'X-Correlation-ID: demo-1' \
  -d '{"store_id":"demo-s","product_id":"demo-p","qty":1}' | jq -r .reservation_id)
curl -s $B/api/checkout -H "$J" -H "Authorization: Bearer $T" -H 'X-Correlation-ID: demo-1' \
  -H 'Idempotency-Key: demo-1' -d "{\"reservation_id\":\"$R\"}"   # repeat: same order id
curl -s $B/api/orders/<order-id> -H "Authorization: Bearer $T"    # until CONFIRMED
```

| What to capture | How | File |
| --- | --- | --- |
| **M6:** RPS, p95, error rate, status breakdown, stock audit, **oversell 0**; three runs and medians | Section 7 | `docs/results/<run-id>/` |
| Smoke and smaller evaluator-style rerun | Section 7, small runs | `docs/results/<run-id>/` |
| Resource graphs, Gateway RED for the same interval | SigNoz dashboards; name them in `facts.json` | `docs/results/<run-id>/` |
| **M7:** correlated logs and trace of one purchase, no secrets | `docker service logs blinkut_<service> 2>&1 \| grep demo-1` for gateway, inventory, checkout, notification; SigNoz trace, with the sampling of section 6 at 100 | `correlated-logs.md` |
| Dashboards populated | Screenshots during a load run | `dashboards/` |
| Alert firing and resolved email | A fault or load that crosses a rule | `alerts.md` |
| `409`, `429` reasons and `5xx` apart; compared with Locust | `hot-sku` run and dashboards | `overload.md` |
| Replayed reservation and webhook add requests, not orders | Repeat the calls above; dashboards | `replay.md` |
| Collector stopped: purchases continue, gap visible, logs resume | `docker service scale blinkut_otel-collector=0`, buy, then `=1` | `collector-outage.md` |
| Incident timeline, MCP prompt and answer, recovery, comparison with cause | `fault-slow-inventory`, then [the prompt](../deploy/observability/README.md#the-prompt) without naming the cause | `investigation.md` |
| Browsing continues while Inventory is slow | `mixed` run during the same fault | `degradation.md` |
| **G1:** consumer killed mid-flow, takeover and convergence | `make fault-kill-consumer` output | `consumer-kill.md` |
| Dead-letter inspection and replay (controlled record) | [Commands](commands.md#dead-letters), in a container: `docker exec <container> service dlq list -source <source>` | `dead-letters.md` |
| Public repository, HTTPS address, deployed SHA, CI run | Section 10; `git rev-parse HEAD` | `deployment.md` |
| OpenAPI, event contracts, architecture, setup, evaluation hooks | Links to [openapi.yaml](openapi.yaml), [events.md](events.md), [architecture](architecture/00-system-overview.svg), this file, [brief](brief.md#test-hooks) | `deployment.md` |
| Idempotent checkout, delayed signed callback, compensation | Purchase above; a `mixed`-profile decline and its returned stock | `purchase.md` |
| Catalog freshness | `curl $B/api/stores/demo-s/products` before and after a reservation | `freshness.md` |
| Nearest-store demonstration | `curl "$B/api/products?lat=<lat>&lng=<lng>"` for two places from `$B/api/locations` | `nearest-store.md` |
| Valid TLS, private routes closed, per-client IP limits | Section 5 checks; OTP requests from two machines | `ingress.md` |
| Data survives a reboot | Buy, `sudo reboot`, read the same order | `reboot.md` |
| Restore into an isolated database (if section 9 is done) | The report in `/opt/blinkut/restores/` | `restore.md` |
| Consistency boundaries, last-unit race, RabbitMQ trade-offs, first bottleneck, 10x projection (marked as such) | Written from the flows and your reports | `explanations.md` |

Last, tick off the brief's [evaluation checklist](brief.md#evaluation-checklist)
and [Flow 10 §10.10](flows/10-load-testing-and-evaluation.md#1010-submission-checklist).
