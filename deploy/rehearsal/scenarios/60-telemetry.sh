#!/usr/bin/env bash
# Telemetry collection across the Swarm against a local stub destination (no
# SigNoz account): application metrics, traces and container logs arrive, one
# metric arrives from each of host, PostgreSQL, Redis and RabbitMQ, and a
# purchase succeeds with the Collector stopped.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

if [[ -z $MONITORING ]]; then
    assert "no Collector without a SigNoz address" equal "$(docker service ls -q --filter "name=${STACK}_otel-collector")" ""
    log "switching monitoring on in the running system"
    echo "SIGNOZ_ENDPOINT=http://rehearsal-otlp:4318" >>"$DEPLOY_ENV_FILE"
    operator bootstrap
fi

COLLECTOR_IMAGE=$(docker service inspect -f '{{.Spec.TaskTemplate.ContainerSpec.Image}}' "${STACK}_otel-collector")
TOOLS_IMAGE="blinkut-tools:$(current_release)"
STUB=rehearsal-otlp
STUB_VOLUME=rehearsal-otlp-data
STUB_CONFIG=rehearsal-otlp-config

stub_stopped() { [[ -z $(docker ps -q --filter "label=com.docker.swarm.service.name=$STUB") ]]; }
stub_running() { docker service ps --filter desired-state=running --format '{{.CurrentState}}' "$STUB" 2>/dev/null | grep -q '^Running '; }
container_gone() { [[ -z $(docker ps -q --filter "label=com.docker.swarm.service.name=${STACK}_$1") ]]; }

cleanup_stub() {
    local status=$?
    if ((status != 0)); then
        log "received metrics so far: $(metric_names | xargs)"
        docker service logs --tail 20 "${STACK}_otel-collector" 2>&1 >&2 || true
    fi
    docker service scale --detach "${STACK}_otel-collector=1" >/dev/null 2>&1 || true
    docker service rm "$STUB" >/dev/null 2>&1 || true
    wait_until 30 "the stub container to stop" stub_stopped || true
    docker volume rm -f "$STUB_VOLUME" >/dev/null 2>&1 || true
    docker config rm "$STUB_CONFIG" >/dev/null 2>&1 || true
}
trap cleanup_stub EXIT

read_stub() {
    docker run --rm --log-driver none --user 0 -v "$STUB_VOLUME:/data:ro" "$TOOLS_IMAGE" sh -c "cat /data/$1.jsonl 2>/dev/null || true"
}

metric_names() {
    read_stub metrics | jq -r '.resourceMetrics[]?.scopeMetrics[]?.metrics[]?.name' | sort -u
}

has_metrics() {
    local have name
    have=$(metric_names)
    for name in "$@"; do
        grep -qxF "$name" <<<"$have" || return 1
    done
}

has_order_log() {
    read_stub logs | jq -s -e --arg id "$1" '
        [ .[].resourceLogs[]?.scopeLogs[]?.logRecords[]?
          | select(.body.stringValue == "order confirmed")
          | select(any(.attributes[]?; .key == "order_id" and .value.stringValue == $id))
        ] | length > 0' >/dev/null 2>&1
}

has_infra_log() {
    read_stub logs | jq -s -e '
        [ .[].resourceLogs[]?.scopeLogs[]?.logRecords[]?
          | select(any(.attributes[]?; .key == "log.source" and .value.stringValue == "infrastructure"))
        ] | length > 0' >/dev/null 2>&1
}

trace_arrived() {
    for _ in 1 2 3 4 5; do
        http GET /api/locations
    done
    read_stub traces | jq -s -e '[ .[].resourceSpans[]?.scopeSpans[]?.spans[]? ] | length > 0' >/dev/null 2>&1
}

log "starting the local stub OTLP destination"
docker volume create "$STUB_VOLUME" >/dev/null
docker config create "$STUB_CONFIG" - >/dev/null <<'YAML'
extensions:
  bearertokenauth/check:
    header: signoz-ingestion-key
    scheme: ""
    filename: /run/secrets/signoz_ingestion_key
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
        auth:
          authenticator: bearertokenauth/check
exporters:
  file/traces:
    path: /data/traces.jsonl
  file/metrics:
    path: /data/metrics.jsonl
  file/logs:
    path: /data/logs.jsonl
service:
  extensions: [bearertokenauth/check]
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [file/traces]
    metrics:
      receivers: [otlp]
      exporters: [file/metrics]
    logs:
      receivers: [otlp]
      exporters: [file/logs]
YAML
docker service create --quiet --detach --name "$STUB" --no-resolve-image \
    --network blinkut-app --user 0:0 --log-driver none \
    --config "source=$STUB_CONFIG,target=/etc/otelcol/stub.yaml" \
    --secret "source=$(latest secret signoz_ingestion_key),target=signoz_ingestion_key,uid=0,gid=0,mode=0400" \
    --mount "type=volume,source=$STUB_VOLUME,target=/data" \
    "$COLLECTOR_IMAGE" --config=/etc/otelcol/stub.yaml >/dev/null
wait_until 60 "the stub OTLP destination to be running" stub_running

log "purchasing and verifying metrics, traces and container logs arrive"
sign_in
buy "$TOKEN"
# shellcheck disable=SC2153 # buy sets it.
order_id=$ORDER

wait_until 60 "application, host, PostgreSQL, Redis, RabbitMQ and Collector metrics" has_metrics \
    http.server.request.duration \
    checkout.orders.confirmed \
    inventory.reservations.confirmed \
    system.cpu.utilization \
    postgresql.backends \
    redis.memory.used \
    rabbitmq.message.current \
    otelcol_exporter_sent_metric_points
wait_until 60 "an application trace to arrive at the stub" trace_arrived
wait_until 30 "the purchase log to arrive at the stub" has_order_log "$order_id"
assert "infrastructure container logs are tagged separately" has_infra_log

log "stopping the Collector and confirming a purchase still succeeds"
docker service scale --detach "${STACK}_otel-collector=0" >/dev/null
wait_until 45 "the Collector to stop" container_gone otel-collector
buy "$TOKEN"

docker service scale --detach "${STACK}_otel-collector=1" >/dev/null
wait_service otel-collector

cleanup_stub
trap - EXIT
assert_healthy
