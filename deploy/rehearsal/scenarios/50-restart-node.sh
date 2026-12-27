#!/usr/bin/env bash
# Restarts the machine. Everything comes back by itself with its data.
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

# Redis comes back last, so that there is a time without trusted revocations.
docker service scale --detach blinkut_redis=0 >/dev/null
restart_node
wait_until 180 "browsing to work" answers 200 GET /api/categories
assert "a valid session is refused while revocations are unknown" answers 503 GET "$order" "$valid"
http GET "$order" "$revoked"
assert "so is a revoked one" equal "$STATUS" 503

docker service scale --detach blinkut_redis=1 >/dev/null
wait_until 120 "the order to be readable" paid "$valid" "$ORDER"
assert_revoked "$order" "$revoked"
assert_healthy
buy "$valid"
assert_healthy
