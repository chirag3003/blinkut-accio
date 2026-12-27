# shellcheck shell=bash
# shellcheck disable=SC2034 # Some variables are for the scripts that source this.
# Shared by the operator commands in this directory. Source it, do not run it.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
STACK=blinkut
DEPENDENCIES=(postgres redis rabbitmq)
# In starting order: Inventory is ready once Catalog's relay has published the
# products, and customers arrive through the Gateway.
APP_SERVICES=(catalog inventory checkout notification gateway)
VOLUMES=(blinkut-postgres-data blinkut-rabbitmq-data blinkut-caddy-data blinkut-caddy-config blinkut-otel-offsets)
# The secrets that the stack mounts as the operator supplies them. Those that
# hold a password inside a URL or a file are derived in publish_secrets.
PLAIN_SECRETS=(postgres_password postgres_monitor_password redis_password redis_monitor_password
    rabbitmq_monitor_password jwt_signing_key otp_hmac_secret
    payment_webhook_secret internal_secret_gateway internal_secret_inventory
    internal_secret_checkout internal_secret_catalog)

log() { printf '%s %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2; }
die() {
    log "ERROR: $*"
    exit 1
}

# wait_until SECONDS WHAT COMMAND... tries once a second until COMMAND passes.
wait_until() {
    local deadline=$((SECONDS + $1)) what=$2
    shift 2
    until "$@"; do
        ((SECONDS < deadline)) || die "timed out waiting for $what"
        sleep 1
    done
}

# --- Settings, lock and release ---------------------------------------------

# load_settings reads the operator's file. The file decides alone: a setting of
# the same name in the calling shell is overridden.
load_settings() {
    local file=${DEPLOY_ENV_FILE:-$ROOT/deploy/.env}
    [[ -r $file ]] || die "no settings in $file: copy deploy/.env.example there and fill it in"
    set -a
    # shellcheck disable=SC1090
    . "$file"
    STATE_DIR=${STATE_DIR:-/opt/blinkut}
    SECRETS_DIR=${SECRETS_DIR:-$STATE_DIR/secrets}
    POSTGRES_DB=${POSTGRES_DB:-blinkut}
    POSTGRES_USER=${POSTGRES_USER:-blinkut}
    POSTGRES_MONITOR_USER=${POSTGRES_MONITOR_USER:-blinkut_monitor}
    REDIS_MONITOR_USER=${REDIS_MONITOR_USER:-blinkut_monitor}
    RABBITMQ_USER=${RABBITMQ_USER:-blinkut}
    RABBITMQ_MONITOR_USER=${RABBITMQ_MONITOR_USER:-blinkut_monitor}
    EDGE_SUBNET=${EDGE_SUBNET:-10.90.0.0/24}
    ALLOWED_ORIGIN=${ALLOWED_ORIGIN:-https://${DOMAIN:?is not set in the settings}}
    JWT_EXTRA_PUBLIC_KEYS=${JWT_PREVIOUS_KEY_ID:+$JWT_PREVIOUS_KEY_ID=/etc/blinkut/jwt-previous-key.pem}
    # Without a SigNoz address there is no Collector and nothing is exported.
    MONITORING=${SIGNOZ_ENDPOINT:+on}
    if [[ -n $MONITORING ]]; then
        OTEL_EXPORTER_OTLP_ENDPOINT=${OTEL_EXPORTER_OTLP_ENDPOINT:-http://otel-collector:4318}
    else
        OTEL_EXPORTER_OTLP_ENDPOINT=
    fi
    set +a
    WAIT_TIMEOUT=${WAIT_TIMEOUT:-300}
    JOB_TIMEOUT=${JOB_TIMEOUT:-900}
    SEED_ARGS=(-stores "${SEED_STORES:-500}" -products "${SEED_PRODUCTS:-20}" -units "${SEED_UNITS:-50000}")
}

require_swarm() {
    local state
    state=$(docker info -f '{{.Swarm.LocalNodeState}} {{.Swarm.ControlAvailable}} {{.Swarm.Nodes}}')
    [[ $state == "active true 1" ]] ||
        die "Docker is not the manager of a single-node Swarm (docker swarm init creates one)"
}

# lock lets one command at a time change the system, until this process ends.
lock() {
    mkdir -p "$STATE_DIR/logs" "$STATE_DIR/releases"
    # A command that another one runs shares its lock.
    [[ /dev/fd/9 -ef $STATE_DIR/deploy.lock ]] || exec 9>"$STATE_DIR/deploy.lock"
    flock -n 9 || die "another deployment command is running"
}

# use_revision takes the release from the checkout, which must be clean: its
# stack file and scripts are part of what is released.
use_revision() {
    [[ -z $(git -C "$ROOT" status --porcelain) ]] || die "the checkout has uncommitted or untracked files"
    REVISION=$(git -C "$ROOT" rev-parse HEAD)
    IMAGE_TAG=$(git -C "$ROOT" rev-parse --short=12 HEAD)
    export IMAGE_TAG
    RELEASE_DIR=$STATE_DIR/releases/$IMAGE_TAG
}

# current_release prints the tag of the last verified release, if there is one.
current_release() {
    if [[ -L $STATE_DIR/releases/current ]]; then
        readlink "$STATE_DIR/releases/current"
    fi
}

# record_release marks the release in RELEASE_DIR, next to its stack.yaml, as
# verified and current.
record_release() {
    local name
    printf '%s\n' "$REVISION" >"$RELEASE_DIR/revision"
    for name in "${APP_SERVICES[@]}" tools; do
        docker image inspect -f "blinkut-$name:$IMAGE_TAG {{.Id}}" "blinkut-$name:$IMAGE_TAG"
    done >"$RELEASE_DIR/images"
    date -u +%FT%TZ >"$RELEASE_DIR/verified-at"
    ln -sfn "$IMAGE_TAG" "$STATE_DIR/releases/current"
}

# --- Images, networks and volumes -------------------------------------------

# build_images builds the commit itself, not the working tree. An image that
# exists is reused, and never replaced by one of another revision.
build_images() {
    local name image built target
    for name in "${APP_SERVICES[@]}" tools; do
        image=blinkut-$name:$IMAGE_TAG
        if built=$(docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image" 2>/dev/null); then
            [[ $built == "$REVISION" ]] || die "$image exists but was built from '$built', not $REVISION"
            continue
        fi
        log "building $image"
        target=service
        [[ $name != tools ]] || target=tools
        git -C "$ROOT" archive "$REVISION" | docker build --quiet --target "$target" --build-arg "SERVICE=$name" \
            --label "org.opencontainers.image.revision=$REVISION" --tag "$image" - >/dev/null
    done
}

# ensure_network NAME [SUBNET]
ensure_network() {
    local found
    if found=$(docker network inspect -f '{{range .IPAM.Config}}{{.Subnet}}{{end}}' "$1" 2>/dev/null); then
        [[ -z ${2:-} || $found == "$2" ]] || die "network $1 has subnet $found, not $2: the Gateway would trust the wrong proxies"
        return
    fi
    log "creating network $1"
    docker network create --driver overlay ${2:+--subnet "$2"} "$1" >/dev/null
}

ensure_networks() {
    ensure_network blinkut-edge "$EDGE_SUBNET"
    ensure_network blinkut-app
    ensure_network blinkut-data
}

# check_volume NAME fails unless this is the volume that was provisioned. The
# Swarm keeps the identity of each in a config, so losing a volume is noticed.
check_volume() {
    local want found
    want=$(docker config inspect -f '{{index .Spec.Labels "blinkut.volume-id"}}' "volume_$1" 2>/dev/null) ||
        die "volume $1 was never provisioned"
    found=$(docker volume inspect -f '{{index .Labels "blinkut.volume-id"}}' "$1" 2>/dev/null) ||
        die "volume $1 is missing. An empty one will not replace it: restore the volume, or remove config volume_$1 to accept the loss"
    [[ $found == "$want" ]] || die "volume $1 is not the one that was provisioned"
}

# ensure_volume NAME provisions a volume once. One that exists without a record,
# from an interrupted run or an earlier Swarm, is adopted as it is.
ensure_volume() {
    local id
    if ! docker config inspect "volume_$1" >/dev/null 2>&1; then
        if ! docker volume inspect "$1" >/dev/null 2>&1; then
            log "creating volume $1"
            docker volume create --label "blinkut.volume-id=$(openssl rand -hex 16)" "$1" >/dev/null
        fi
        id=$(docker volume inspect -f '{{index .Labels "blinkut.volume-id"}}' "$1")
        [[ -n $id ]] || die "volume $1 exists but was not created by these scripts"
        echo "$id" | docker config create --label "blinkut.volume-id=$id" "volume_$1" - >/dev/null
    fi
    check_volume "$1"
}

# --- Versioned secrets and configs ------------------------------------------

# latest secret|config NAME prints the newest version's full name, if any.
latest() {
    docker "$1" ls --format '{{.Name}}' | { grep -xE "blinkut_$2_v[0-9]+" || true; } | sort -V | tail -n 1
}

# publish secret|config NAME stores standard input, without its trailing blank
# lines, and prints the full name. Content equal to the newest version's keeps
# that version, so that nothing restarts. A salted digest tells, because the
# Swarm does not give a secret back.
publish() {
    local kind=$1 name=$2 content current salt known='' version=0
    content=$(cat)
    [[ -n ${content//[[:space:]]/} ]] || die "$kind $name is empty"
    current=$(latest "$kind" "$name")
    if [[ -n $current ]]; then
        known=$(docker "$kind" inspect -f '{{index .Spec.Labels "blinkut.digest"}}' "$current")
        version=${current##*_v}
    fi
    salt=${known%%:*}
    if [[ -n $known && $known == "$salt:$(printf '%s' "$salt$content" | sha256sum | cut -d' ' -f1)" ]]; then
        echo "$current"
        return
    fi
    salt=$(openssl rand -hex 16)
    current=blinkut_${name}_v$((version + 1))
    log "publishing $kind $current"
    if [[ $kind == config || $content == *$'\n'* ]]; then
        printf '%s\n' "$content"
    else
        printf '%s' "$content"
    fi | docker "$kind" create \
        --label "blinkut.digest=$salt:$(printf '%s' "$salt$content" | sha256sum | cut -d' ' -f1)" "$current" - >/dev/null
    echo "$current"
}

# publish_secret NAME FILE [TEMPLATE] publishes the content of a file in
# SECRETS_DIR, put in place of %s in the template. Without the file it keeps the
# newest version. It exports <NAME>_SECRET for the stack.
publish_secret() {
    local file=$SECRETS_DIR/$2 template=${3:-%s} value version
    if [[ -e $file ]]; then
        value=$(<"$file") || die "cannot read $file"
        [[ -n ${value//[[:space:]]/} ]] || die "$file is empty"
        [[ $template == %s || $value =~ ^[A-Za-z0-9._~-]+$ ]] ||
            die "$file may hold only letters, digits and . _ ~ -, because it becomes part of a URL"
        # shellcheck disable=SC2059
        version=$(printf "$template" "$value" | publish secret "$1")
    else
        version=$(latest secret "$1")
        [[ -n $version ]] || die "secret $2 is missing: put it in $file"
    fi
    export "${1^^}_SECRET=$version"
}

publish_secrets() {
    local name
    if [[ -d $SECRETS_DIR && -n $(find -L "$SECRETS_DIR" -mindepth 1 -perm /077) ]]; then
        die "others can read files in $SECRETS_DIR: chmod 600 them"
    fi
    # Nobody needs to know these, so they are made here if they are missing.
    for name in postgres_monitor_password redis_monitor_password rabbitmq_monitor_password; do
        [[ -e $SECRETS_DIR/$name || -n $(latest secret "$name") ]] ||
            (umask 077 && openssl rand -hex 32 >"$SECRETS_DIR/$name")
    done
    for name in "${PLAIN_SECRETS[@]}"; do
        publish_secret "$name" "$name"
    done
    if [[ -n $MONITORING ]]; then
        publish_secret signoz_ingestion_key signoz_ingestion_key
    else
        export SIGNOZ_INGESTION_KEY_SECRET=unused
    fi
    publish_secret database_url postgres_password "postgres://$POSTGRES_USER:%s@postgres:5432/$POSTGRES_DB?sslmode=disable"
    publish_secret redis_url redis_password 'redis://:%s@redis:6379'
    publish_secret rabbitmq_url rabbitmq_password "amqp://$RABBITMQ_USER:%s@rabbitmq:5672/"
    publish_secret rabbitmq_login rabbitmq_password "default_user = $RABBITMQ_USER\ndefault_pass = %s"
}

publish_configs() {
    RABBITMQ_CONF_CONFIG=$(publish config rabbitmq_conf <"$ROOT/deploy/rabbitmq/rabbitmq.conf")
    CADDY_CONF_CONFIG=$(publish config caddy_conf <"$ROOT/deploy/proxy/Caddyfile")
    SITE_INDEX_CONFIG=$(publish config site_index <"$ROOT/deploy/site/index.html")
    SITE_DOCS_CONFIG=$(publish config site_docs <"$ROOT/deploy/site/docs.html")
    SITE_OPENAPI_CONFIG=$(publish config site_openapi <"$ROOT/docs/openapi.yaml")
    SITE_DIAGRAM_CONFIG=$(publish config site_diagram <"$ROOT/docs/architecture/architecture.svg")
    COLLECTOR_YAML_CONFIG=$(publish config collector_yaml <"$ROOT/deploy/observability/collector.yaml")
    # Public, and only read when JWT_PREVIOUS_KEY_ID names it.
    if [[ -n ${JWT_PREVIOUS_KEY_ID:-} ]]; then
        [[ -r ${JWT_PREVIOUS_PUBLIC_KEY_FILE:-} ]] || die "JWT_PREVIOUS_KEY_ID needs a readable JWT_PREVIOUS_PUBLIC_KEY_FILE"
        JWT_PREVIOUS_KEY_CONFIG=$(publish config jwt_previous_key <"$JWT_PREVIOUS_PUBLIC_KEY_FILE")
    else
        JWT_PREVIOUS_KEY_CONFIG=$(echo none | publish config jwt_previous_key)
    fi
    export SITE_INDEX_CONFIG SITE_DOCS_CONFIG SITE_OPENAPI_CONFIG SITE_DIAGRAM_CONFIG
    export CADDY_CONF_CONFIG RABBITMQ_CONF_CONFIG COLLECTOR_YAML_CONFIG JWT_PREVIOUS_KEY_CONFIG
}

# --- Stack ------------------------------------------------------------------

# render_stack FILE resolves every setting. The file then deploys the same way
# later, whatever the settings and environment files say by then.
render_stack() {
    mkdir -p "$(dirname "$1")"
    docker stack config -c "$ROOT/deploy/stack.yaml" | awk '
        /^[^ ]/ { extension = /^x-/ }
        /^    [^ ]/ { envfile = /^    env_file:/ }
        extension || envfile { next }
        { gsub(/\$/, "$$"); print }' >"$1.new"
    mv "$1.new" "$1"
}

# deploy_services FILE SERVICE... applies only these services of a rendered
# stack. The empty environment keeps the file's empty values empty.
deploy_services() {
    local file=$1
    shift
    awk -v keep=" $* " '
        /^[^ ]/ { section = $1; shown = 1 }
        section == "services:" && /^  [^ ]/ { name = $1; sub(/:$/, "", name); shown = index(keep, " " name " ") }
        shown' "$file" |
        env -i PATH="$PATH" HOME="$HOME" DOCKER_HOST="${DOCKER_HOST:-}" DOCKER_CONTEXT="${DOCKER_CONTEXT:-}" \
            docker stack deploy --detach=true --resolve-image never -c - "$STACK" >/dev/null
}

# stack_facts FILE prints one line per service of a rendered stack: name,
# replicas, update order, PostgreSQL connections, reserved CPUs, reserved bytes.
# The last three are per replica.
stack_facts() {
    awk '
        function flush() { if (name) print name, replicas, order, connections, cpus, memory; name = "" }
        /^[^ ]/ { flush(); services = /^services:/ }
        !services { next }
        { depth = (match($0, /[^ ]/) - 1) / 2; key = $1; sub(/:$/, "", key); value = $2; gsub(/"/, "", value); path[depth] = key }
        depth == 1 { flush(); name = key; replicas = 1; order = "stop-first"; connections = cpus = memory = 0 }
        depth == 3 && path[2] == "deploy" && key == "replicas" { replicas = value }
        depth == 3 && path[2] == "environment" && key ~ /^PG_[A-Z]+_MAX$/ { connections += value }
        depth == 4 && path[3] == "labels" && key == "blinkut.dedicated-connections" { connections += value }
        depth == 4 && path[3] == "update_config" && key == "order" { order = value }
        depth == 5 && path[4] == "reservations" && key == "cpus" { cpus = value }
        depth == 5 && path[4] == "reservations" && key == "memory" { memory = value }
        END { flush() }' "$1"
}

# peak FILE COLUMN adds up one column of stack_facts for every replica, with the
# largest extra task of any start-first update. Services update one at a time.
peak() {
    stack_facts "$1" | awk -v column="$2" '
        { total += $2 * $column; if ($3 == "start-first" && $column > extra) extra = $column }
        END { printf "%.2f\n", total + extra }'
}

check_connection_budget() {
    local need limit
    need=$(peak "$1" 4)
    need=$((${need%.*} + ${ADMIN_CONNECTIONS:-5} + ${MONITORING_CONNECTIONS:-3}))
    limit=$(sql "SELECT current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int
        - current_setting('reserved_connections')::int")
    ((need <= limit)) ||
        die "the services need up to $need PostgreSQL connections during an update, but it allows $limit: lower the pool caps or replicas, or raise PG_MAX_CONNECTIONS"
    log "connection budget: $need of $limit"
}

check_resources() {
    local cpus memory have_cpus have_memory
    cpus=$(peak "$1" 5)
    memory=$(peak "$1" 6)
    read -r have_cpus have_memory < <(docker info -f '{{.NCPU}} {{.MemTotal}}')
    awk -v c="$cpus" -v m="$memory" -v hc="$have_cpus" -v hm="$have_memory" 'BEGIN { exit !(c <= hc && m <= hm) }' ||
        die "an update reserves up to $cpus CPUs and $((${memory%.*} >> 20)) MiB, but this host has $have_cpus and $((have_memory >> 20)) MiB"
}

# --- Running services -------------------------------------------------------

service_exists() { docker service inspect "${STACK}_$1" >/dev/null 2>&1; }

# containers SERVICE prints the containers of the tasks that should be running.
containers() {
    local task
    for task in $(docker service ps -q --filter desired-state=running "${STACK}_$1"); do
        docker inspect --type task -f '{{with .Status.ContainerStatus}}{{.ContainerID}}{{end}}' "$task"
    done
}

# definition PATH is a template for what makes a task out of date. A service's
# complete definition would not do: Docker adds defaults to it, not to a task's.
definition() {
    printf '{{with %s.ContainerSpec}}{{json .Image}}{{json .Command}}{{json .Args}}{{json .Env}}{{json .Mounts}}' "$1"
    printf '{{json .Secrets}}{{json .Configs}}{{json .Healthcheck}}{{json .User}}{{json .Hostname}}{{end}}'
    printf '{{json %s.Resources}}{{json %s.Networks}}{{json %s.LogDriver}}{{%s.ForceUpdate}}' "$1" "$1" "$1" "$1"
}

# converged SERVICE passes once every replica runs the service's present
# definition, healthy, and nothing else runs. A paused update never converges.
converged() {
    local want replicas state tasks task
    want="running $(docker service inspect -f "$(definition .Spec.TaskTemplate)" "${STACK}_$1")" || return 1
    replicas=$(docker service inspect -f '{{.Spec.Mode.Replicated.Replicas}}' "${STACK}_$1")
    state=$(docker service inspect -f '{{with .UpdateStatus}}{{.State}}{{end}}' "${STACK}_$1")
    [[ $state != paused ]] || die "the update of $1 failed and is paused: $(task_errors "$1")"
    [[ $state != updating ]] || return 1
    tasks=$(docker service ps -q --filter desired-state=running "${STACK}_$1")
    [[ $(wc -w <<<"$tasks") == "$replicas" ]] || return 1
    for task in $tasks; do
        [[ $(docker inspect --type task -f "{{.Status.State}} $(definition .Spec)" "$task") == "$want" ]] || return 1
    done
}

task_errors() { docker service ps --no-trunc --format '{{.Error}}' "${STACK}_$1" | grep . | sort -u | head -n 3 | paste -sd ';'; }

# wait_service SERVICE [SECONDS]
wait_service() {
    local deadline=$((SECONDS + ${2:-$WAIT_TIMEOUT}))
    until converged "$1"; do
        if ((SECONDS >= deadline)); then
            docker service ps "${STACK}_$1" >&2
            die "$1 did not converge: $(task_errors "$1")"
        fi
        sleep 1
    done
}

# ready SERVICE asks every replica itself. An answer through the service's
# virtual address could hide a failed one.
ready() {
    local container found=0
    if [[ $1 == notification ]]; then # No HTTP: its consumer must be attached.
        notification_consumes
        return
    fi
    for container in $(containers "$1"); do
        docker exec "$container" sh -c 'wget -q -T 5 -O /dev/null "http://127.0.0.1$HTTP_ADDR/readyz"' 2>/dev/null || return 1
        found=1
    done
    ((found))
}

notification_consumes() {
    docker exec "$(containers rabbitmq)" rabbitmqctl -q list_queues name consumers 2>/dev/null |
        awk '$1 == "notification.queue" && $2 > 0 { found = 1 } END { exit !found }'
}

wait_ready() { wait_until "${2:-$WAIT_TIMEOUT}" "every replica of $1 to be ready" ready "$1"; }

# sql QUERY runs in the PostgreSQL container, where the local socket is trusted.
sql() {
    docker exec "$(containers postgres)" psql -XAtq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"
}

# ensure_monitoring_accounts creates or updates the least-privilege Collector
# accounts in PostgreSQL and RabbitMQ from their mounted secrets. Redis defines
# its ACL user directly in its startup command.
ensure_monitoring_accounts() {
    docker exec -i "$(containers postgres)" psql -XAtq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
        -v "user=$POSTGRES_MONITOR_USER" <<'SQL' >/dev/null
SET client_min_messages = warning;
SELECT format(
    CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'user')
         THEN 'ALTER ROLE %I WITH LOGIN PASSWORD %L'
         ELSE 'CREATE ROLE %I WITH LOGIN PASSWORD %L' END,
    :'user',
    trim(both E' \n\r\t' from pg_read_file('/run/secrets/postgres_monitor_password'))
) \gexec
SELECT format('GRANT pg_monitor TO %I', :'user') \gexec
SQL
    docker exec "$(containers rabbitmq)" sh -eu -c '
        u=$1
        p=$(cat /run/secrets/rabbitmq_monitor_password)
        if rabbitmqctl -q list_users | awk -v u="$u" "\$1 == u {found=1} END {exit !found}"; then
            rabbitmqctl -q change_password "$u" "$p" >/dev/null
        else
            rabbitmqctl -q add_user "$u" "$p" >/dev/null
        fi
        rabbitmqctl -q set_user_tags "$u" monitoring >/dev/null
        rabbitmqctl -q set_permissions -p / "$u" "" "" "" >/dev/null
    ' -- "$RABBITMQ_MONITOR_USER"
}

# --- One-off jobs -----------------------------------------------------------

job_state() { docker service ps --format '{{.CurrentState}}' "$1" 2>/dev/null | head -n 1; }
job_ended() { [[ $(job_state "$1") =~ ^(Complete|Failed|Rejected|Shutdown|Orphaned|Remove) ]]; }

# run_job TAG COMMAND [ARGS...] runs a command of that release's tools image once,
# on the data network and with the database URL alone. The fixed name lets one
# job of a kind exist. Its log is printed and kept. A failed job is not retried.
run_job() {
    local tag=$1 command=$2 job=${STACK}-job-$2 secret state logfile
    shift 2
    if docker service inspect "$job" >/dev/null 2>&1; then
        job_ended "$job" || die "an earlier $command job is still running: docker service ps $job"
        docker service rm "$job" >/dev/null
    fi
    secret=$(latest secret database_url)
    [[ -n $secret ]] || die "the database_url secret has not been published"
    log "running $command"
    docker service create --quiet --detach --name "$job" --mode replicated-job --restart-condition none \
        --no-resolve-image --network blinkut-data --log-driver json-file --log-opt max-size=20m \
        --log-opt labels=com.docker.swarm.service.name \
        --secret "source=$secret,target=database_url,uid=65532,gid=65532,mode=0400" \
        --env DATABASE_URL_FILE=/run/secrets/database_url \
        "blinkut-tools:$tag" "$command" "$@" >/dev/null
    wait_until "$JOB_TIMEOUT" "the $command job, which keeps running" job_ended "$job"
    state=$(job_state "$job")
    logfile=$STATE_DIR/logs/$(date -u +%Y%m%dT%H%M%SZ)-$command.log
    docker service logs --raw "$job" 2>&1 | tee "$logfile"
    if [[ $state != Complete* ]]; then
        docker service ps --no-trunc --format '{{.Error}}' "$job" | tee -a "$logfile" >&2
        docker service rm "$job" >/dev/null
        die "$command failed and may have done part of its work. Read $logfile before you run it again"
    fi
    docker service rm "$job" >/dev/null
}

# projections_behind counts the products and stock rows that have not changed
# since a moment and whose projection still lacks their version.
projections_behind() {
    sql "SELECT (SELECT count(*) FROM catalog.products p LEFT JOIN inventory.product_projection i ON i.product_id = p.id
            WHERE p.updated_at <= '$1' AND NOT p.is_evaluation AND (i.version IS NULL OR i.version < p.price_version))
        + (SELECT count(*) FROM inventory.stocks s LEFT JOIN catalog.inventory_projection c USING (store_id, product_id)
            WHERE s.updated_at <= '$1' AND (c.version IS NULL OR c.version < s.version))"
}

projections_current() { [[ $(projections_behind "$1") == 0 ]]; }

wait_projections() {
    wait_until "$WAIT_TIMEOUT" "the product and stock projections to catch up" projections_current "$(sql 'SELECT clock_timestamp()')"
}
