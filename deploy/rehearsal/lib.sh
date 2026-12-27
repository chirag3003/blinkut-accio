# shellcheck shell=bash
# shellcheck disable=SC2034 # Some variables are for the scenarios.
# Shared by the scenarios. It includes the operator commands' own library, so
# sql, containers, wait_service, ready and the rest are there too.
# shellcheck source=../scripts/lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/../scripts/lib.sh"
load_settings

CLIENT_IMAGE=curlimages/curl:8.17.0@sha256:935d9100e9ba842cdb060de42472c7ca90cfe9a7c96e4dacb55e79e560b3ff40
OUTPUT=$WORK/operator.log # Everything that the operator commands printed.

# assert WHAT COMMAND...
assert() {
    local what=$1
    shift
    "$@" || die "expected: $what"
    log "ok: $what"
}
equal() { [[ $1 == "$2" ]] || { log "got '$1', want '$2'"; return 1; }; }

# operator TARGET [VARIABLE=value...] runs a make target as the operator would.
operator() { make --no-print-directory -C "$CHECKOUT" "$@" 2>&1 | tee -a "$OUTPUT"; }

# refused PATTERN COMMAND... passes if the command fails and says why.
refused() {
    local pattern=$1 output
    shift
    if output=$("$@" 2>&1); then
        die "expected a refusal ($pattern) from: $*"
    fi
    grep -qE -- "$pattern" <<<"$output" || die "refused, but without '$pattern': $output"
    log "ok: refused with '$pattern'"
}

# with_settings NAME=value... -- COMMAND... changes settings for one command.
with_settings() {
    local file
    file=$(mktemp "$WORK/settings.XXXXXX")
    cat "$DEPLOY_ENV_FILE" >"$file"
    while [[ $1 != -- ]]; do
        printf '%s\n' "$1" >>"$file"
        shift
    done
    shift
    DEPLOY_ENV_FILE=$file "$@"
}

# --- A customer, inside the edge network where the proxy will be -------------

start_client() {
    docker service create --quiet --detach --name rehearsal-client --network blinkut-edge --no-resolve-image \
        --entrypoint sleep "$CLIENT_IMAGE" infinity >/dev/null
    wait_until 120 "the client container" client true
}
client() { docker exec "$(docker ps -q --filter label=com.docker.swarm.service.name=rehearsal-client)" "$@" 2>/dev/null; }

# http METHOD PATH [TOKEN] [JSON] [HEADER...] sets STATUS and BODY. STATUS is 000
# when there was no answer.
http() {
    local method=$1 path=$2 token=${3:-} json=${4:-} out header args=()
    shift $(($# < 4 ? $# : 4))
    [[ -z $token ]] || args+=(-H "Authorization: Bearer $token")
    [[ -z $json ]] || args+=(-H 'Content-Type: application/json' --data "$json")
    for header in "$@"; do args+=(-H "$header"); done
    if out=$(client curl -s -m 10 -X "$method" -w '\n%{http_code}' "${args[@]}" "http://gateway:8080$path"); then
        STATUS=${out##*$'\n'} BODY=${out%$'\n'*}
    else
        STATUS=000 BODY=
    fi
}

answers() { # STATUS METHOD PATH [TOKEN...]
    local want=$1
    shift
    http "$@"
    [[ $STATUS == "$want" ]]
}

# assert_revoked PATH TOKEN waits until every Gateway replica answers 401, which
# six in a row show, as requests take turns. A replica that cannot trust its
# revocations yet may answer 503. Any other answer is a failure at once.
assert_revoked() {
    local deadline=$((SECONDS + 30)) refusals=0 unsure=0
    while ((refusals < 6)); do
        http GET "$1" "$2"
        case $STATUS in
        401) refusals=$((refusals + 1)) ;;
        503) refusals=0 unsure=$((unsure + 1)) ;;
        *) die "a revoked session got $STATUS from $1" ;;
        esac
        ((SECONDS < deadline)) || die "a revoked session still gets $STATUS from $1"
    done
    log "ok: a revoked session is refused by every replica (503 before that: $unsure)"
}

# sign_in sets TOKEN for a new Customer, by phone number and one-time code.
sign_in() {
    http POST /api/auth/otp/request '' "{\"phone\":\"+9198$(printf '%08d' $((RANDOM * RANDOM % 100000000)))\"}"
    assert "a one-time code is sent" equal "$STATUS" 200
    http POST /api/auth/otp/verify '' "{\"challenge_id\":$(jq .challenge_id <<<"$BODY"),\"otp\":\"123456\"}"
    assert "a Customer signs in" equal "$STATUS" 200
    TOKEN=$(jq -r .access_token <<<"$BODY")
}

# buy TOKEN takes one unit of the first product in stock near the first locality
# all the way to a paid order, and sets ORDER.
buy() {
    local at product reservation key
    key=$(openssl rand -hex 8)
    http GET /api/locations
    at=$(jq -r '.locations[0] | "\(.latitude) \(.longitude)"' <<<"$BODY")
    wait_until 30 "a product in stock" in_stock "${at% *}" "${at#* }"
    product=$(jq -r '.products[0].id' <<<"$BODY")
    wait_until 30 "a Reservation of $product" answers 200 POST /api/cart/reserve "$1" \
        "{\"product_id\":\"$product\",\"qty\":1,\"latitude\":${at% *},\"longitude\":${at#* }}" "Idempotency-Key: $key"
    reservation=$(jq -r .reservation_id <<<"$BODY")
    wait_until 30 "the checkout" answers 200 POST /api/checkout "$1" "{\"reservation_id\":\"$reservation\"}" "Idempotency-Key: pay-$key"
    ORDER=$(jq -r .id <<<"$BODY")
    wait_until 60 "order $ORDER to be paid" paid "$1" "$ORDER"
    log "ok: order $ORDER is paid and confirmed"
}
in_stock() { answers 200 GET "/api/products?lat=$1&lng=$2&in_stock=true" && [[ $(jq '.products | length' <<<"$BODY") != 0 ]]; }
paid() { answers 200 GET "/api/orders/$2" "$1" && [[ $(jq -r .status <<<"$BODY") == CONFIRMED ]]; }

# --- The system as a whole --------------------------------------------------

# assert_healthy waits until every service has converged and is ready. End every
# scenario with it: the next one starts from there.
assert_healthy() {
    local service
    for service in "${DEPENDENCIES[@]}" "${APP_SERVICES[@]}" caddy; do
        wait_service "$service"
    done
    for service in "${APP_SERVICES[@]}"; do
        wait_ready "$service"
    done
    wait_projections
    assert "no unit is oversold or lost" equal "$(sql 'SELECT count(*) FROM inventory.stocks s
        WHERE available + reserved + sold <> total_stocked OR sold <> (SELECT coalesce(sum(qty), 0) FROM inventory.reservations r
            WHERE r.store_id = s.store_id AND r.product_id = s.product_id AND r.status = $$CONFIRMED$$)')" 0
    assert_no_leaks
}

# assert_no_leaks looks for every secret value in what people and tools can read.
assert_no_leaks() {
    local file service
    for file in "$SECRETS_DIR"/*; do
        sed -n '2p;1{/BEGIN/!p}' "$file"
    done >"$WORK/secret-values"
    {
        cat "$OUTPUT"
        find "$STATE_DIR/logs" "$STATE_DIR/releases" -type f -exec cat {} +
        for service in $(docker service ls --format '{{.Name}}' --filter "name=${STACK}_"); do
            docker service inspect "$service"
            docker service logs --raw "$service" 2>&1
        done
    } >"$WORK/readable"
    assert "a value of every secret to look for" equal "$(grep -c . "$WORK/secret-values")" "$(find "$SECRETS_DIR" -type f | wc -l)"
    assert "no secret in the logs, service definitions or release records" \
        equal "$(grep -cFf "$WORK/secret-values" "$WORK/readable")" 0
}

# restart_node reboots the machine: every container dies and Docker starts again.
restart_node() {
    DOCKER_HOST=$HOST_DOCKER_HOST docker restart "$NODE" >/dev/null
    wait_until 60 "the node's Docker" docker_answers
}
# replaced SERVICE CONTAINERS passes once none of these is current.
replaced() {
    local container now
    now=$(containers "$1")
    [[ -n $now ]] || return 1
    for container in $2; do
        [[ $now != *"$container"* ]] || return 1
    done
}
docker_answers() { docker node ls >/dev/null 2>&1; }
