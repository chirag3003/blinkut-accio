#!/usr/bin/env bash
# Kills every container in turn. The Swarm replaces them, orders survive, and a
# revoked session stays refused even while Redis has lost the revocations.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

sign_in
revoked=$TOKEN
assert "the Customer logs out" answers 204 POST /api/auth/logout "$revoked"
sign_in
valid=$TOKEN
buy "$valid"
# shellcheck disable=SC2153 # buy sets it.
order=/api/orders/$ORDER
assert_revoked "$order" "$revoked"

for service in "${DEPENDENCIES[@]}" "${APP_SERVICES[@]}"; do
    log "killing $service"
    old=$(containers "$service")
    # shellcheck disable=SC2086
    docker rm -f $old >/dev/null
    if [[ $service == redis ]]; then
        assert "protected requests are refused without Redis" answers 503 GET "$order" "$valid"
        assert "browsing goes on without Redis" answers 200 GET /api/categories
    fi
    wait_until 60 "a new container of $service" replaced "$service" "$old"
    wait_service "$service"
    [[ " ${DEPENDENCIES[*]} " == *" $service "* ]] || wait_ready "$service"
done

log "Redis is back but empty, and the revocations cannot be read from PostgreSQL"
postgres=$(containers postgres)
docker pause "$postgres" >/dev/null
redis() { docker exec "$(containers redis)" sh -c "REDISCLI_AUTH=\$(cat /run/secrets/redis_password) redis-cli $1"; }
redis FLUSHALL >/dev/null
assert "Redis answers" equal "$(redis PING)" PONG
assert "a valid session is refused until the revocations are trusted" answers 503 GET /api/cart "$valid"
http GET /api/cart "$revoked"
refusal=$STATUS
docker unpause "$postgres" >/dev/null
assert "so is a revoked one" equal "$refusal" 503

wait_until 60 "the valid session to be accepted again" paid "$valid" "$ORDER"
assert_revoked "$order" "$revoked"
buy "$valid"
assert_healthy
