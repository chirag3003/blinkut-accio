#!/usr/bin/env bash
# Group leader for one stack. stdin is held open only by the test binary.
set -eu
prefix=$1
with_broker=${2:-with-broker}
dir=$(mktemp -d "${TMPDIR:-/tmp}/$prefix.XXXXXXXX")
containers=()
cleanup() {
    local status=0
    rm -rf "$dir"
    if [ "${#containers[@]}" -gt 0 ]; then
        docker rm -fv "${containers[@]}" >/dev/null || status=1
    fi
    return "$status"
}
trap cleanup EXIT
trap 'exit 1' PIPE
start_dep() {
    local name="$prefix-$1"
    shift
    docker run -d --name "$name" "$@" >/dev/null
}

# A tiny network namespace holder keeps Docker's ephemeral ports across kills.
net_ports=(-p 127.0.0.1::5432 -p 127.0.0.1::6379)
if [ "$with_broker" = "with-broker" ]; then
    net_ports+=(-p 127.0.0.1::5672)
fi
containers=("$prefix-net")
start_dep net --hostname rabbitmq "${net_ports[@]}" \
    redis:8-alpine tail -f /dev/null
network="container:$prefix-net"

containers=("$prefix-postgres" "$prefix-redis" "${containers[@]}")
pids=()
start_dep postgres --network "$network" \
    -e POSTGRES_PASSWORD=test -e POSTGRES_INITDB_ARGS=--nosync \
    postgres:18-alpine \
    postgres -c max_connections=300 -c shared_buffers=16MB \
    -c fsync=off -c synchronous_commit=off -c full_page_writes=off &
pids+=($!)
start_dep redis --network "$network" \
    redis:8-alpine redis-server --save "" --appendonly no &
pids+=($!)
if [ "$with_broker" = "with-broker" ]; then
    containers=("$prefix-rabbitmq" "${containers[@]}")
    start_dep rabbitmq --network "$network" \
        -e RABBITMQ_DEFAULT_USER=test -e RABBITMQ_DEFAULT_PASS=test \
        -e 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 1:1 +A 4' \
        rabbitmq:4-management-alpine &
    pids+=($!)
fi
for pid in "${pids[@]}"; do
    wait "$pid"
done

echo "$dir"
docker port "$prefix-net" 5432/tcp
docker port "$prefix-net" 6379/tcp
if [ "$with_broker" = "with-broker" ]; then
    docker port "$prefix-net" 5672/tcp
else
    # Valid unused loopback address so services requiring RABBITMQ_URL still start.
    echo "127.0.0.1:1"
fi

if ! read -r done; then
    # Test runner crashed. Remove volumes and kill any surviving service binaries
    # in this private process group, including ourselves.
    trap - EXIT
    cleanup || echo "cleanup failed for $prefix" >&2
    kill -KILL -- "-$$"
fi
