#!/usr/bin/env bash
# Kills the Catalog replica that is reading the stock stream while stock is
# changing, and prints what happened until the projected stock equals Inventory's
# again. It changes no stock itself: run it under load. STOCK_WAIT and
# READER_WAIT (seconds) bound the waits before the kill.
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

load_settings
require_swarm
lock
tools=blinkut-tools:$(current_release)

timeline() { printf '%s  %s\n' "$(date -u +%T.%3NZ)" "$*"; }

# readers prints the running Catalog containers whose projector holds the leader
# lock. Only that replica reads the stock stream; a standby waits for the lock.
# PostgreSQL sees every client at the Swarm load balancer's address, so the
# connection is found by its source port, which stays the same.
readers() {
    local ports port container connections
    ports=$(sql "SELECT a.client_port FROM pg_stat_activity a JOIN pg_locks l USING (pid)
        WHERE a.application_name = 'catalog-projector' AND l.locktype = 'advisory' AND l.granted") || return 1
    for container in $(containers catalog); do
        connections=$(docker run --rm --net "container:$container" --entrypoint cat "$tools" /proc/net/tcp 2>/dev/null) || continue
        for port in $ports; do
            # local address:port, remote address:5432, established
            ! grep -qE "$(printf ':%04X [0-9A-F]{8}:1538 01 ' "$port")" <<<"$connections" || echo "$container"
        done
    done
}

# one_reader sets reader if exactly one replica other than $1 is reading.
one_reader() {
    reader=$(readers) || return 1
    [[ -n $reader && $reader != *$'\n'* && $reader != "${1:-}" ]]
}

stock_version() { sql 'SELECT coalesce(sum(version), 0) FROM inventory.stocks'; }
stock_changed_since() { (($(stock_version) > $1)); }

# mismatches counts the stock rows that changed before a moment and are not
# projected yet, and those whose projected value differs at the same version.
mismatches() {
    sql "SELECT count(*) FROM inventory.stocks s LEFT JOIN catalog.inventory_projection c USING (store_id, product_id)
        WHERE (s.updated_at <= '$1' AND (c.version IS NULL OR c.version < s.version))
            OR (c.version = s.version AND c.available_qty <> s.available)"
}
matches() { [[ $(mismatches "$1") == 0 ]]; }

wait_until "${READER_WAIT:-30}" "exactly one reader: cannot identify which Catalog replica reads the stock stream" one_reader
victim=$reader
before=$(containers catalog)
wait_until "${STOCK_WAIT:-60}" "a stock change: stock is not changing, so start a load first" \
    stock_changed_since "$(stock_version)"
timeline "replica ${victim:0:12} is reading the stock stream, and stock is changing"

docker kill "$victim" >/dev/null
killed=$SECONDS
at_kill=$(stock_version)
timeline "killed ${victim:0:12}"

wait_until "$WAIT_TIMEOUT" "another replica to read the stock stream" one_reader "$victim"
kind="the Swarm's replacement"
[[ $before != *"$reader"* ]] || kind="a standby"
timeline "replica ${reader:0:12}, $kind, took over after $((SECONDS - killed)) s"

wait_until "$WAIT_TIMEOUT" "a stock change after the kill: stock stopped changing" stock_changed_since "$at_kill"
since=$(sql 'SELECT clock_timestamp()')
wait_until "$WAIT_TIMEOUT" "projected stock to equal Inventory" matches "$since"
timeline "projected stock equals Inventory again, $((SECONDS - killed)) s after the kill"
wait_service catalog
