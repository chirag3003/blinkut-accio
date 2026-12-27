#!/usr/bin/env bash
# The stack in its default size, which does not fit a rehearsal: rendered and
# compared with Flow 09 §9.5, but not started.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

cd "$ROOT/deploy" || exit
env -i PATH="$PATH" HOME="$HOME" WORK="$WORK" DEPLOY_ENV_FILE="$ROOT/deploy/.env.example" bash -s <<'RENDER'
. scripts/lib.sh
load_settings
export IMAGE_TAG=example
for name in $(grep -oE '\{[A-Z_]+_(SECRET|CONFIG):\?' stack.yaml | tr -d '{:?'); do
    export "$name=blinkut_example_v1"
done
render_stack "$WORK/default.yaml"
RENDER

# Name, replicas, update order and PostgreSQL connections per replica: the pools
# of §9.5 and two dedicated ones where there is an outbox relay and a consumer.
assert "the replicas, update orders and pools of Flow 09" equal \
    "$(stack_facts "$WORK/default.yaml" | cut -d' ' -f1-4)" \
    "caddy 1 stop-first 0
catalog 2 start-first 22
checkout 2 start-first 37
gateway 2 start-first 10
inventory 2 start-first 52
notification 1 stop-first 10
otel-collector 1 stop-first 0
postgres 1 stop-first 0
rabbitmq 1 stop-first 0
redis 1 stop-first 0"
assert "a peak of 304 service connections" equal "$(peak "$WORK/default.yaml" 4)" 304.00
log "default reservations at the peak of an update: $(peak "$WORK/default.yaml" 5) CPUs, $(($(peak "$WORK/default.yaml" 6 | cut -d. -f1) >> 20)) MiB"
assert "a rendered stack deploys as it is" docker stack config -c "$WORK/default.yaml" >/dev/null

# Every setting of the stack is in the example, with the same default.
grep -v '^ *#' stack.yaml | grep -oE '\$\{[A-Z_]+:-[^}]*\}' | sort -u | sed 's/^..//; s/}$//' | while IFS= read -r setting; do
    grep -qxF -- "#${setting%%:-*}=${setting#*:-}" .env.example ||
        die "deploy/.env.example does not list ${setting%%:-*} with the default '${setting#*:-}'"
done
log "ok: the example lists every setting of the stack"
