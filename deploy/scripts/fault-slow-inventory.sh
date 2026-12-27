#!/usr/bin/env bash
# Makes Inventory slow to its callers for a while, from the host:
#   fault-slow-inventory.sh SECONDS
# Every Inventory container gets a network delay (DELAY_MS, default 4000) on what
# it sends on the application network, which is longer than the callers wait. Its
# own database, Redis and RabbitMQ traffic is not delayed. The delay is removed
# at the end, and also on failure or interruption. After a SIGKILL, run it again
# with 1 second.
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

# Has tc and ip. It runs in the network namespace of an Inventory container.
NETEM_IMAGE=nicolaka/netshoot:v0.14@sha256:7f08c4aff13ff61a35d30e30c5c1ea8396eac6ab4ce19fd02d5a4b3b5d0d09a2

duration=${1:-}
delay=${DELAY_MS:-4000}
[[ $duration =~ ^[1-9][0-9]*$ && $delay =~ ^[1-9][0-9]*$ ]] ||
    die "usage: make fault-slow-inventory SECONDS=n [DELAY_MS=4000]"
load_settings
require_swarm
lock

in_network_of() { docker run --rm --net "container:$1" --cap-add NET_ADMIN "$NETEM_IMAGE" "${@:2}"; }

targets=() # "container interface"
for container in $(containers inventory); do
    address=$(docker inspect -f '{{(index .NetworkSettings.Networks "blinkut-app").IPAddress}}' "$container")
    interface=$(in_network_of "$container" ip -o -4 addr show | awk -v a="$address" 'index($4, a "/") == 1 { print $2 }')
    [[ -n $interface ]] || die "no interface with $address in Inventory container $container"
    targets+=("$container $interface")
done
((${#targets[@]})) || die "no Inventory container is running"

sleeper=
remove() {
    local status=$? target container interface left=0
    trap - EXIT
    trap '' INT TERM HUP PIPE # A second signal must not leave the delay behind.
    set +e
    [[ -z $sleeper ]] || kill "$sleeper" 2>/dev/null
    for target in "${targets[@]}"; do
        read -r container interface <<<"$target"
        # A container that is gone took its delay with it.
        [[ $(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null) == true ]] || continue
        in_network_of "$container" tc qdisc del dev "$interface" root >/dev/null 2>&1
        if ! qdiscs=$(in_network_of "$container" tc qdisc show dev "$interface") || [[ $qdiscs == *netem* ]]; then
            log "ERROR: the delay may still be on $container: run make fault-slow-inventory SECONDS=1"
            left=1
        fi
    done
    ((left)) && exit 1
    log "the network delay is removed"
    exit "$status"
}
trap remove EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP PIPE

for target in "${targets[@]}"; do
    read -r container interface <<<"$target"
    in_network_of "$container" tc qdisc replace dev "$interface" root netem delay "${delay}ms" limit 100000
done
log "Inventory is delayed by ${delay} ms in ${#targets[@]} containers for $duration s"
# In the background, so that a signal is handled at once.
sleep "$duration" &
sleeper=$!
wait "$sleeper"
