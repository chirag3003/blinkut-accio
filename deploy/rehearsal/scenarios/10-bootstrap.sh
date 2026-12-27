#!/usr/bin/env bash
# From an empty Swarm to a paid order. Before that, bootstrap refuses what is not
# right, and continues after each refusal.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

started() { docker service ls -q --filter "name=${STACK}_$1"; }

log "a secret is missing"
mv "$SECRETS_DIR/otp_hmac_secret" "$WORK/otp_hmac_secret"
refused 'secret otp_hmac_secret is missing' operator bootstrap
mv "$WORK/otp_hmac_secret" "$SECRETS_DIR/otp_hmac_secret"
chmod 644 "$SECRETS_DIR/otp_hmac_secret"
refused 'others can read files' operator bootstrap
chmod 600 "$SECRETS_DIR/otp_hmac_secret"
touch "$CHECKOUT/untracked"
refused 'uncommitted or untracked files' operator bootstrap
rm "$CHECKOUT/untracked"
refused 'reserves up to 3000' with_settings GATEWAY_CPU_RESERVATION=1000 -- operator bootstrap
assert "no service or volume was created" equal "$(docker service ls -q)$(docker volume ls -q)" ""

log "PostgreSQL allows too few connections"
refused 'need up to 55 PostgreSQL connections.*allows 37' with_settings PG_MAX_CONNECTIONS=40 -- operator bootstrap
assert "no application service or job was started" equal "$(started catalog)$(started gateway)$(started job)" ""

log "a provisioned volume disappears"
docker service rm blinkut_rabbitmq >/dev/null
wait_until 60 "the volume to be free" docker volume rm blinkut-rabbitmq-data 2>/dev/null
refused 'volume blinkut-rabbitmq-data is missing' operator bootstrap
assert "the volume was not replaced" equal "$(docker volume ls -q --filter name=rabbitmq)" ""
docker config rm volume_blinkut-rabbitmq-data >/dev/null # Accepts the loss.

log "bootstrap"
operator bootstrap
start_client

assert "500 stores, 10 localities, 5 categories, 20 products and 50000 units" equal \
    "$(sql "SELECT (SELECT count(*) FROM catalog.stores), (SELECT count(*) FROM catalog.localities), (SELECT count(*) FROM catalog.categories),
        (SELECT count(*) FROM catalog.products), (SELECT sum(available) FROM inventory.stocks)")" "500|10|5|20|50000"

for service in "${APP_SERVICES[@]}" "${DEPENDENCIES[@]}"; do
    echo "$service: $(docker service inspect -f '{{range .Spec.TaskTemplate.ContainerSpec.Secrets}}{{.File.Name}}{{"\n"}}{{end}}' "${STACK}_$service" | sort | xargs)"
done >"$WORK/grants"
assert "each service receives only the secrets it needs" equal "$(<"$WORK/grants")" \
    "catalog: database_url internal_secret_catalog internal_secret_gateway internal_secret_inventory rabbitmq_url redis_url
inventory: database_url internal_secret_catalog internal_secret_checkout internal_secret_gateway internal_secret_inventory rabbitmq_url redis_url
checkout: database_url internal_secret_checkout payment_webhook_secret rabbitmq_url
notification: database_url rabbitmq_url
gateway: database_url internal_secret_gateway jwt_signing_key otp_hmac_secret redis_url
postgres: postgres_monitor_password postgres_password
redis: redis_monitor_password redis_password
rabbitmq: /etc/rabbitmq/conf.d/60-login.conf rabbitmq_monitor_password"
assert "only the proxy publishes ports: 80 and 443, on the host itself" equal \
    "$(docker service ls -q | xargs docker service inspect -f '{{$name := .Spec.Name}}{{with .Spec.EndpointSpec}}{{range .Ports}}{{$name}}:{{.PublishedPort}}/{{.Protocol}}/{{.PublishMode}} {{end}}{{end}}' | xargs)" \
    "blinkut_caddy:80/tcp/host blinkut_caddy:443/tcp/host"

tag=$(current_release)
for image in "${APP_SERVICES[@]}" tools; do
    files=$(docker run --rm --user 0 --entrypoint find "blinkut-$image:$tag" / -xdev -type f \
        \( -name '.env*' -o -name '*.pem' -o -name '*.key' \) ! -path '/etc/ssl*' ! -path '/usr/share/*')
    assert "no environment file or key in blinkut-$image" equal "$files" ""
    assert "blinkut-$image is labelled with the commit" equal \
        "$(docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.revision"}}' "blinkut-$image:$tag")" "$(git -C "$CHECKOUT" rev-parse HEAD)"
done
assert "the tools image has every command" equal \
    "$(docker run --rm "blinkut-tools:$tag" ls /usr/local/bin | xargs)" "$(cd "$CHECKOUT/cmd" && echo *)"
assert "the tools image has every migration" equal \
    "$(docker run --rm "blinkut-tools:$tag" find services -name '*.sql' | sort)" \
    "$(cd "$CHECKOUT" && find services -path '*/db/migrations/*.sql' | sort)"

sign_in
buy "$TOKEN"
assert_healthy
