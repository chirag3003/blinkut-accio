#!/usr/bin/env bash
# Takes an empty single-node Swarm to a running, seeded system (Flow 09 §9.9).
# Run it again after a failure: it continues, and it never seeds a second time,
# replaces a volume or touches orders. On a newer commit it migrates, then
# updates the running services one at a time.
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

# The database itself remembers its seed, so the memory lives and dies with the
# data. Reservations are proof enough in one restored from a dump.
seeded() {
    sql "SELECT coalesce(shobj_description(oid, 'pg_database'), '') LIKE 'seeded %'
        OR EXISTS (SELECT 1 FROM inventory.reservations) FROM pg_database WHERE datname = current_database()"
}

load_settings
require_swarm
lock
use_revision
current=$(current_release)
[[ -z $current || $current == "$IMAGE_TAG" ]] || log "replacing release $current with $IMAGE_TAG"
stack=$RELEASE_DIR/stack.yaml

publish_secrets
publish_configs
render_stack "$stack"
check_resources "$stack"
ensure_networks
for volume in "${VOLUMES[@]}"; do
    ensure_volume "$volume"
done
build_images

log "starting ${DEPENDENCIES[*]}"
deploy_services "$stack" "${DEPENDENCIES[@]}"
for service in "${DEPENDENCIES[@]}"; do
    wait_service "$service"
done
check_connection_budget "$stack"
ensure_monitoring_accounts

if [[ -n $MONITORING ]]; then
    log "starting otel-collector"
    deploy_services "$stack" otel-collector
    wait_service otel-collector
else
    log "no SIGNOZ_ENDPOINT: running without monitoring"
fi

run_job "$IMAGE_TAG" migrate
is_seeded=$(seeded)
if [[ $is_seeded == t ]]; then
    log "already seeded"
else
    run_job "$IMAGE_TAG" seed "${SEED_ARGS[@]}"
    sql "COMMENT ON DATABASE \"$POSTGRES_DB\" IS 'seeded $(date -u +%FT%TZ)'"
fi

for service in "${APP_SERVICES[@]}"; do
    log "starting $service"
    deploy_services "$stack" "$service"
    wait_service "$service"
    wait_ready "$service"
done
# Last, so that the public reaches only a system that is ready.
log "starting caddy"
deploy_services "$stack" caddy
wait_service caddy
wait_projections
record_release
log "release $IMAGE_TAG is running"
