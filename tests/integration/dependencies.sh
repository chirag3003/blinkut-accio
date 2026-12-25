#!/usr/bin/env bash
# Group leader for one stack. stdin is held open only by the test binary.
set -eu
prefix=$1
dir=$(mktemp -d "${TMPDIR:-/tmp}/$prefix.XXXXXXXX")
containers=()
cleanup() {
    local status=0
    rm -rf "$dir"
    for id in "${containers[@]}"; do
        docker rm -fv "$id" >/dev/null || status=1
    done
    return "$status"
}
trap cleanup EXIT
trap 'exit 1' PIPE
run() {
    local name="$prefix-$1" id
    shift
    id=$(docker create --name "$name" "$@")
    containers=("$id" "${containers[@]}")
    docker start "$id" >/dev/null
}

# A tiny network namespace holder keeps Docker's ephemeral ports across kills.
run net --hostname rabbitmq -p 127.0.0.1::5432 -p 127.0.0.1::6379 -p 127.0.0.1::5672 \
    redis:8-alpine tail -f /dev/null
network="container:$prefix-net"
run postgres --network "$network" -e POSTGRES_PASSWORD=test postgres:18-alpine \
    postgres -c max_connections=300 -c shared_buffers=16MB
run redis --network "$network" redis:8-alpine
run rabbitmq --network "$network" -e RABBITMQ_DEFAULT_USER=test -e RABBITMQ_DEFAULT_PASS=test \
    -e 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 1:1 +A 4' rabbitmq:4-management-alpine
echo "$dir"
for port in 5432 6379 5672; do
    docker port "$prefix-net" "$port/tcp"
done

if ! read -r done; then
    # Test runner crashed. Remove volumes and kill any surviving service binaries
    # in this private process group, including ourselves.
    trap - EXIT
    cleanup || echo "cleanup failed for $prefix" >&2
    kill -KILL -- "-$$"
fi
