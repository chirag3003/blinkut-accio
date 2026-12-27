#!/usr/bin/env bash
# Bootstrap again on a system with orders: it seeds nothing, restarts nothing
# and changes no volume.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

snapshot() {
    local service
    sql "SELECT count(*), sum(total_stocked), sum(sold) FROM inventory.stocks"
    sql "SELECT count(*), max(id) FROM catalog.stores"
    sql "SELECT id, status FROM checkout.orders ORDER BY id"
    for service in "${DEPENDENCIES[@]}" "${APP_SERVICES[@]}" caddy; do
        containers "$service"
    done
    docker volume inspect -f '{{.Name}} {{index .Labels "blinkut.volume-id"}}' "${VOLUMES[@]}"
    docker secret ls -q | sort
}

sign_in
buy "$TOKEN"
snapshot >"$WORK/before"
# A seed with these settings would add a store.
with_settings SEED_STORES=501 SEED_UNITS=50100 -- operator bootstrap
snapshot >"$WORK/after"
assert "bootstrap changed nothing" diff "$WORK/before" "$WORK/after"

log "without the secret files the published versions stay in use"
mv "$SECRETS_DIR" "$WORK/secrets-away"
operator bootstrap
mv "$WORK/secrets-away" "$SECRETS_DIR"
snapshot >"$WORK/after"
assert "bootstrap changed nothing" diff "$WORK/before" "$WORK/after"

log "a newer commit replaces the services and keeps the orders"
orders=$(sql "SELECT id, status FROM checkout.orders ORDER BY id")
git -C "$CHECKOUT" -c user.name=rehearsal -c user.email=rehearsal@blinkut.test commit --quiet --allow-empty -m "Another release"
operator bootstrap
assert "the newer commit is running" test "$(current_release)" = "$(git -C "$CHECKOUT" rev-parse --short=12 HEAD)"
assert "the orders survived" test "$orders" = "$(sql "SELECT id, status FROM checkout.orders ORDER BY id")"

refused 'another deployment command is running' flock "$STATE_DIR/deploy.lock" make -C "$CHECKOUT" bootstrap
assert_healthy
