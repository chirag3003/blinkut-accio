#!/usr/bin/env bash
# The system as the public meets it: HTTPS through the proxy from two machines
# outside the node, and nothing else within their reach.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

# This machine's own Docker, where the node is one container among others.
outside() { DOCKER_HOST=$HOST_DOCKER_HOST docker "$@"; }
address() { outside inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }

node_ip=$(address "$NODE")
clients=("$NODE-client-a" "$NODE-client-b")
trap 'outside rm -f "${clients[@]}" >/dev/null 2>&1 || true' EXIT
for client in "${clients[@]}"; do
    outside run --quiet -d --label blinkut.rehearsal --name "$client" --entrypoint sleep "$CLIENT_IMAGE" infinity >/dev/null
done
a=${clients[0]} b=${clients[1]}
ip_a=$(address "$a") ip_b=$(address "$b")

# trust_proxy gives the clients the authority that issued the local certificate.
trust_proxy() {
    local client
    docker exec "$(containers caddy)" cat /data/caddy/pki/authorities/local/root.crt >"$WORK/proxy-ca.crt"
    for client in "${clients[@]}"; do
        outside exec -i "$client" sh -c 'cat >/tmp/ca.crt' <"$WORK/proxy-ca.crt"
    done
}

# visit CLIENT PATH [CURL-ARGS...] asks the public address over HTTPS, and sets
# STATUS, BODY and HEADERS.
visit() {
    local client=$1 path=$2 out
    shift 2
    out=$(outside exec -i "$client" curl -s -m 10 --cacert /tmp/ca.crt --resolve "$DOMAIN:443:$node_ip" \
        -D /tmp/headers -w '\n%{http_code}' "$@" "https://$DOMAIN$path") || true
    STATUS=${out##*$'\n'} BODY=${out%$'\n'*}
    HEADERS=$(outside exec "$client" cat /tmp/headers 2>/dev/null | tr -d '\r') || HEADERS=
}
header() { sed -n "s/^$1: //Ip" <<<"$HEADERS"; }
visits() { # STATUS CLIENT PATH [CURL-ARGS...]
    local want=$1
    shift
    visit "$@"
    [[ $STATUS == "$want" ]]
}
redis_cli() { docker exec "$(containers redis)" sh -c "REDISCLI_AUTH=\$(cat /run/secrets/redis_password) redis-cli $1"; }

log "HTTPS"
trust_proxy
wait_until 60 "a certificate and an answer" visits 200 "$a" /api/categories
for path in /.well-known/jwks.json /healthz /healthz/catalog /api/locations; do
    assert "$path is public" visits 200 "$a" "$path"
done
assert "the certificate is from the local authority" equal \
    "$(outside exec "$a" curl -s -o /dev/null --cacert /tmp/ca.crt --resolve "$DOMAIN:443:$node_ip" -w '%{certs}' "https://$DOMAIN/healthz" |
        grep -c '^Issuer:.*Caddy Local Authority')" 2
refused 'curl: \(60\)' outside exec "$a" curl -sS -m 10 --resolve "$DOMAIN:443:$node_ip" "https://$DOMAIN/healthz"
assert "HTTP redirects to HTTPS" equal \
    "$(outside exec "$a" curl -s -m 10 -o /dev/null --resolve "$DOMAIN:80:$node_ip" -w '%{http_code} %{redirect_url}' "http://$DOMAIN/api/products?lat=1&lng=2")" \
    "308 https://$DOMAIN/api/products?lat=1&lng=2"

log "the start page and the API reference"
page() { # PATH TEXT
    visit "$a" "$1"
    assert "$1 is served" equal "$STATUS $(grep -cF "$2" <<<"$BODY")" "200 1"
}
page / '<title>Blinkut: flash sale backend</title>'
page /docs '<title>Blinkut API reference</title>'
page /openapi.yaml 'openapi: 3.0.3'
page /architecture.svg '</svg>'

log "private routes"
http GET /readyz
assert "the Gateway itself answers readiness" equal "$STATUS" 200
for path in /readyz /READYZ /readyz/ //readyz /%72eadyz /api/../readyz /api/%2e%2e/readyz /api/..%2Freadyz /./readyz \
    /internal/eval/setup /internal/eval/seed /internal/geo/rebuild /internal/products/snapshot /internal/inventory/snapshot \
    /api/../internal/inventory/snapshot /metrics /debug/pprof/ /config/; do
    visit "$a" "$path" --path-as-is
    assert "$path is not served" equal "$STATUS:$BODY" 404:
done
# As a server might read a request target that no browser sends.
visit "$a" / --request-target '/readyz#/../api/categories'
assert "a fragment does not smuggle a path in" equal "$(grep -c signing_keys <<<"$BODY")" 0

log "private ports"
assert "nothing but the proxy's ports is published" equal \
    "$(docker ps --format '{{.Ports}}' | tr ',' '\n' | grep -oE ':[0-9]+->[0-9]+/[a-z]+' | sed 's/^://' | sort -u | xargs)" \
    "443->443/tcp 80->80/tcp"
# The proxy's admin, the databases, the broker and its management and metrics,
# the services, and the Collector's receivers, health and metrics.
closed() { # PORT
    local status=0
    outside exec "$a" curl -s -m 5 -o /dev/null "http://$node_ip:$1/" || status=$?
    [[ $status == 7 ]] # Could not connect.
}
for port in 2019 5432 6379 5672 15672 15692 25672 4369 8080 8081 8082 8083 4317 4318 8888 13133; do
    assert "port $port is not reachable from outside" closed "$port"
done

log "correlation and signed callbacks"
sign_in
buy "$TOKEN"
assert "the payment provider's callbacks reach the Gateway" equal \
    "$(sql "SELECT count(*) FILTER (WHERE status = 'DELIVERED') > 0, count(*) FILTER (WHERE last_error IS NOT NULL)
        FROM checkout.mock_webhook_deliveries")" "t|0"
event=ingress-$(openssl rand -hex 8)
correlation=ingress-$(openssl rand -hex 8)
# A real callback of that order under a new ID, spaced as no encoder would.
body=$(sql "SELECT convert_from(payload, 'UTF8') FROM checkout.mock_webhook_deliveries WHERE status = 'DELIVERED' LIMIT 1" |
    jq -c --arg id "$event" '.event_id = $id' | sed 's/,"/ ,  "/g; s/^{/{ /')
stamp=$(date +%s)
# <<< ends a body with a newline, so the signed bytes end with one too.
signature=t=$stamp,v1=$(printf '%s.%s\n' "$stamp" "$body" |
    openssl dgst -sha256 -hmac "$(<"$SECRETS_DIR/payment_webhook_secret")" -r | cut -d' ' -f1)
callback() { # BODY
    visit "$a" /api/payments/webhook -H 'Content-Type: application/json' -H "X-Signature: $signature" \
        -H "X-Correlation-ID: $correlation" --data-binary @- <<<"$1"
}
callback "$body "
assert "a changed body is rejected" equal "$STATUS" 401
callback "$body"
assert "a signed callback from outside is accepted" equal "$STATUS" 200
assert "the correlation ID comes back" equal "$(header X-Correlation-ID)" "$correlation"
assert "Checkout received the exact body, under that correlation ID" equal \
    "$(sql "SELECT encode(payload, 'hex'), correlation_id FROM checkout.webhook_inbox WHERE event_id = '$event'")" \
    "$(printf '%s\n' "$body" | od -An -v -tx1 | tr -d ' \n')|$correlation"

log "client addresses"
printf 'RATE_LIMIT_CATALOG_RATE=0.001\nRATE_LIMIT_CATALOG_BURST=3\n' >"$WORK/gateway.env"
with_settings "GATEWAY_ENV_FILE=$WORK/gateway.env" -- operator bootstrap >/dev/null
redis_cli FLUSHALL >/dev/null # Full buckets. Also ends every session.
wait_until 60 "a budget to spend" visits 200 "$a" /api/categories
for left in 1 0; do
    visit "$a" /api/categories
    assert "client A has $left requests left" equal "$STATUS $(header X-RateLimit-Remaining)" "200 $left"
done
assert "client A's budget is spent" visits 429 "$a" /api/categories
for forged in 203.0.113.7 "203.0.113.8, 203.0.113.9" "$ip_b"; do
    visit "$a" /api/categories -H "X-Forwarded-For: $forged" -H "X-Real-IP: $forged" -H "Forwarded: for=$forged"
    assert "client A gains nothing by claiming to be $forged" equal "$STATUS" 429
done
visit "$b" /api/categories
assert "client B has its own budget, untouched" equal "$STATUS $(header X-RateLimit-Remaining)" "200 2"

# Who the Gateway believes: the edge subnet, where the proxy is, and no other.
http GET /api/categories '' '' 'X-Forwarded-For: 203.0.113.10'
docker exec "$(containers catalog)" wget -q -T 5 -O /dev/null --header 'X-Forwarded-For: 203.0.113.11' http://gateway:8080/api/categories
addresses=$(redis_cli "--scan --pattern 'ratelimit:catalog:*'" | sed 's/^ratelimit:catalog://')
assert "both clients are known by their own addresses" equal "$(grep -cxF -e "$ip_a" -e "$ip_b" <<<"$addresses")" 2
assert "an address forwarded from the edge subnet is believed" grep -qxF 203.0.113.10 <<<"$addresses"
assert "no other forged address was ever observed" equal "$(grep '^203\.0\.113\.' <<<"$addresses")" 203.0.113.10
assert "the edge subnet is the configured one" equal \
    "$(docker network inspect -f '{{range .IPAM.Config}}{{.Subnet}}{{end}}' blinkut-edge)" "$EDGE_SUBNET"
assert "and the Gateway trusts only that" equal \
    "$(docker service inspect -f '{{range .Spec.TaskTemplate.ContainerSpec.Env}}{{println .}}{{end}}' blinkut_gateway | grep ^TRUSTED_PROXIES=)" \
    "TRUSTED_PROXIES=$EDGE_SUBNET"
operator bootstrap >/dev/null

log "no credential in the proxy's error log"
docker service scale --detach blinkut_gateway=0 >/dev/null
wait_until 60 "the Gateway to be gone" visits 502 "$a" /api/categories
visit "$a" /api/payments/webhook -H 'Authorization: Bearer do-not-log-token' -H 'Cookie: refresh=do-not-log-cookie' \
    -H 'X-Signature: do-not-log-signature' -H "X-Correlation-ID: $correlation" --data '{}'
assert "the proxy reports the failure" equal "$STATUS" 502
logs=$(docker service logs --raw "${STACK}_caddy" 2>&1)
assert "and logs it" grep -q "$correlation" <<<"$logs"
assert "without any of them" equal "$(grep -c do-not-log <<<"$logs")" 0
docker service scale --detach blinkut_gateway=1 >/dev/null

log "the certificate survives the proxy"
served() { outside exec "$a" curl -s -m 10 -o /dev/null --cacert /tmp/ca.crt --resolve "$DOMAIN:443:$node_ip" -w '%{certs}' "https://$DOMAIN/healthz"; }
wait_service gateway
wait_until 60 "the Gateway to answer again" visits 200 "$a" /healthz
certificate=$(served)
old=$(containers caddy)
docker rm -f "$old" >/dev/null
wait_until 60 "a new proxy" replaced caddy "$old"
wait_service caddy
wait_until 60 "it to answer" visits 200 "$a" /healthz
assert "the new proxy serves the same certificate" equal "$(served)" "$certificate"
assert_healthy
