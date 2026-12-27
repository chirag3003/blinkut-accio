#!/usr/bin/env bash
# Restores a backup (Flow 09 §9.8). Nothing here runs by itself.
#
#   restore.sh load BACKUP      loads it into a new database beside the live one,
#                               checks it and records the result
#   restore.sh switch DATABASE  makes a database that passed the live one
#
# BACKUP is the name of an off-host backup, or a .dump or .dump.gpg file. An
# encrypted one needs the private key: from BACKUP_KEY_FILE, or else from
# standard input. It is held in memory and removed before the command ends.
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"
# shellcheck source=s3.sh
. "$(dirname "$0")/s3.sh"

command=${1:-} target=${2:-}
[[ $command =~ ^(load|switch)$ && -n $target && $# == 2 ]] ||
    die "usage: restore.sh load BACKUP | switch DATABASE (make restore BACKUP=... | make restore-switch DATABASE=...)"
load_settings
# shellcheck source=backup-lib.sh
. "$(dirname "$0")/backup-lib.sh"
require_swarm
lock
RESTORE_DIR=$STATE_DIR/restores
private_dir "$RESTORE_DIR"

# --- Load ---------------------------------------------------------------------

# decrypt IN OUT
decrypt() {
    local key options=()
    keys=$(mktemp -d -p /dev/shm blinkut-key.XXXXXX 2>/dev/null || mktemp -d)
    if [[ -n ${BACKUP_KEY_FILE:-} ]]; then
        [[ -r $BACKUP_KEY_FILE ]] || die "cannot read BACKUP_KEY_FILE"
        key=$BACKUP_KEY_FILE
    else
        [[ ! -t 0 ]] || log "paste the private key that backups are encrypted to, then press Ctrl-D"
        key=$keys/private
        cat >"$key"
    fi
    gpg --homedir "$keys" --batch --no-options --quiet --import "$key" 2>/dev/null || die "that is not a private key"
    rm -f "$keys/private"
    # A key with a passphrase asks for it on the terminal, if there is one.
    (: </dev/tty) 2>/dev/null || options=(--batch --no-tty)
    gpg --homedir "$keys" --no-options --quiet --pinentry-mode loopback "${options[@]}" \
        --output "$2" --decrypt "$1" || die "cannot decrypt: a wrong key or passphrase, or a damaged archive"
    forget_key
}

forget_key() {
    [[ -n $keys ]] || return 0
    gpgconf --homedir "$keys" --kill all 2>/dev/null || true
    rm -rf "$keys"
    keys=''
}

# finding CHECK ok|fail|info DETAIL adds one line to the report.
finding() {
    printf '%s|%s|%s\n' "$1" "$2" "$3" >>"$report"
    log "$2: $1: $3"
}

finish_load() {
    local status=$?
    trap - EXIT
    trap '' INT TERM HUP
    forget_key
    rm -rf "$work"
    if ((status != 0)); then
        finding result fail "failed at $step"
        # A database that was only partly loaded tells nothing.
        if [[ -n $created && $step != checks ]]; then
            query postgres "DROP DATABASE IF EXISTS \"$database\" WITH (FORCE)" || log "drop $database by hand"
        fi
        log "the live database was not touched. Report: $report"
    fi
}

load() {
    local stamp file='' manifest='' encrypted='' plain role roles name found schema owner available applied findings
    stamp=$(date -u +%Y%m%d%H%M%S)
    database=${POSTGRES_DB}_restore_$stamp
    report=$RESTORE_DIR/$stamp.txt
    keys='' created=''
    step=preflight
    rm -rf "$BACKUP_DIR"/.restore-*
    private_dir "$BACKUP_DIR"
    work=$BACKUP_DIR/.restore-$stamp
    mkdir "$work"
    trap finish_load EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM HUP
    finding backup info "$target into $database"
    find_postgres

    step=fetch
    if [[ -f $target ]]; then
        [[ $target =~ \.dump(\.gpg)?$ ]] || die "$target is neither a .dump nor a .dump.gpg file"
        file=$target
        manifest=${target%.gpg}
        manifest=${manifest%.dump}.manifest
        [[ -r $manifest ]] || manifest=''
    else
        [[ $target =~ ^$BACKUP_NAME$ ]] ||
            die "$target is neither a file nor the name of a backup. Local ones: $(cd "$BACKUP_DIR" && echo blinkut-*.dump)"
        load_s3
        manifest=$work/manifest
        s3_get "$target.manifest" "$manifest" || die "cannot download the manifest of $target"
        file=$work/$target.dump.gpg
        s3_get "$target.dump.gpg" "$file" || die "cannot download $target"
    fi

    step=integrity
    plain=$file
    if [[ $file == *.gpg ]]; then
        encrypted=$file
        plain=$work/dump
        [[ -z $manifest || $(sha256_of "$encrypted") == "$(manifest_value "$manifest" encrypted_sha256)" ]] ||
            die "the archive is damaged: it is not what was uploaded"
        step=decryption
        decrypt "$encrypted" "$plain"
        step=integrity
    fi
    [[ -z $manifest || $(sha256_of "$plain") == "$(manifest_value "$manifest" sha256)" ]] ||
        die "the archive is damaged: it is not the dump that was taken"
    verify_archive "$plain" || die "the archive is damaged: it cannot be read"
    if [[ -n $manifest ]]; then
        finding integrity ok "checksums match, taken $(manifest_value "$manifest" created_at) at release $(manifest_value "$manifest" release)"
    else
        finding integrity ok "readable; there is no manifest to compare it with"
    fi

    # A dump holds no roles: every one that it names must be here already.
    step=roles
    roles=$(pg pg_restore -f - --schema-only <"$plain" |
        sed -nE 's/^(ALTER .* OWNER TO|GRANT .* TO) "?([^";]+)"?( WITH GRANT OPTION)?;$/\2/p' | sort -u)
    for role in $roles "$POSTGRES_USER"; do
        [[ $role != PUBLIC ]] || continue
        found=$(query postgres "SELECT 1 FROM pg_roles WHERE rolname = :'role'" "role=$role")
        [[ $found == 1 ]] || die "role $role does not exist: create it before restoring"
    done
    finding "roles" ok "present: $(xargs <<<"$roles")"

    step=restore
    query postgres "CREATE DATABASE \"$database\" TEMPLATE template0"
    created=1
    pg pg_restore -U "$POSTGRES_USER" -d "$database" --exit-on-error --single-transaction <"$plain" ||
        die "pg_restore failed"

    step=checks
    # Each history must be an unbroken start of the migrations in this checkout.
    for schema in "${SCHEMAS[@]}"; do
        owner=$schema
        [[ $schema != auth ]] || owner=gateway
        available=$(find "$ROOT/services/$owner/db/migrations" -name '*.sql' -printf '%f\n' | sed 's/_.*//; s/^0*//' | sort -n)
        applied=$(query "$database" "SELECT version_id FROM public.${schema}_versions
            WHERE is_applied AND version_id > 0 GROUP BY 1 ORDER BY 1") || applied=''
        if [[ -n $applied && $applied == "$(head -n "$(wc -l <<<"$applied")" <<<"$available")" ]]; then
            finding "migrations of $schema" ok "$(wc -l <<<"$applied") of $(wc -l <<<"$available") applied"
        else
            finding "migrations of $schema" fail "applied '$(xargs <<<"$applied")' is not a start of '$(xargs <<<"$available")'"
        fi
    done
    findings=$(pg psql -Xq -v ON_ERROR_STOP=1 -v app_role="$POSTGRES_USER" -U "$POSTGRES_USER" -d "$database" \
        <"$ROOT/deploy/scripts/restore-checks.sql") || die "the checks could not run"
    while IFS='|' read -r name found role; do
        finding "$name" "$found" "$role"
    done <<<"$findings"
    ! grep -q '|fail|' "$report" || die "the restored database did not pass: it is kept as $database for inspection"

    finding result ok "passed"
    query postgres "COMMENT ON DATABASE \"$database\" IS 'blinkut restore passed'"
    log "report: $report"
    log "nothing uses it yet. To move traffic there: make restore-switch DATABASE=$database"
    echo "$database"
}

# --- Switch -------------------------------------------------------------------

# writers prints what could still write to the live database.
writers() {
    local service replicas job
    for service in "${APP_SERVICES[@]}"; do
        replicas=0
        ! service_exists "$service" ||
            replicas=$(docker service inspect -f '{{.Spec.Mode.Replicated.Replicas}}' "${STACK}_$service")
        if [[ $replicas != 0 || -n $(docker ps -q --filter "label=com.docker.swarm.service.name=${STACK}_$service") ]]; then
            echo "$service"
        fi
    done
    for job in $(docker service ls --format '{{.Name}}' --filter "name=${STACK}-job-"); do
        job_ended "$job" || echo "$job"
    done
}

allow_connections() { query postgres "ALTER DATABASE \"$POSTGRES_DB\" WITH ALLOW_CONNECTIONS true"; }

sessions() {
    query postgres "SELECT count(*) FROM pg_stat_activity WHERE datname = :'db' AND backend_type = 'client backend'" \
        "db=$POSTGRES_DB"
}
unused() { [[ $(sessions) == 0 ]]; }

switch() {
    local busy verdict previous
    [[ $target =~ ^${POSTGRES_DB}_restore_[0-9]{14}$ ]] || die "$target is not a restored database"
    find_postgres
    verdict=$(query postgres "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = :'db'" "db=$target")
    [[ $verdict == 'blinkut restore passed' ]] || die "$target does not exist or did not pass its checks"
    busy=$(writers | xargs)
    [[ -z $busy ]] || die "writers are running: $busy. Stop them first: docker service scale $(printf "${STACK}_%s=0 " "${APP_SERVICES[@]}")"
    busy=$(query postgres "SELECT count(*) FROM pg_stat_activity
        WHERE datname = :'db' AND usename = :'role' AND backend_type = 'client backend'" "db=$POSTGRES_DB" "role=$POSTGRES_USER")
    [[ $busy == 0 ]] || die "writers are running: $busy sessions of $POSTGRES_USER are open in $POSTGRES_DB"

    previous=${POSTGRES_DB}_before_$(date -u +%Y%m%d%H%M%S)
    # Whoever else reads it, such as monitoring, is disconnected for the rename.
    trap 'allow_connections || log "allow connections to $POSTGRES_DB by hand"' EXIT
    query postgres "ALTER DATABASE \"$POSTGRES_DB\" WITH ALLOW_CONNECTIONS false"
    query postgres "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :'db'" "db=$POSTGRES_DB" >/dev/null
    wait_until 30 "the sessions in $POSTGRES_DB to end" unused
    # One transaction: both names change, or neither does. The comment keeps
    # bootstrap from seeding data that came from a seeded database.
    pg psql -XAtq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -c "
        ALTER DATABASE \"$POSTGRES_DB\" RENAME TO \"$previous\";
        ALTER DATABASE \"$previous\" WITH ALLOW_CONNECTIONS true;
        ALTER DATABASE \"$target\" RENAME TO \"$POSTGRES_DB\";
        COMMENT ON DATABASE \"$POSTGRES_DB\" IS 'seeded (restored from $target)'"
    trap - EXIT
    printf '%s %s is now %s, and the database before it is %s\n' "$(date -u +%FT%TZ)" "$target" "$POSTGRES_DB" "$previous" \
        >>"$RESTORE_DIR/switches.log"
    log "$POSTGRES_DB is now the restored database. The one before it is kept as $previous"
    cat >&2 <<NEXT
Before customers return:
  1. Start the services:  make bootstrap
  2. The broker still holds events from after the backup. Rebuild both projections:
       docker exec \$(docker ps -qf label=com.docker.swarm.service.name=${STACK}_catalog | head -n 1) service projection rebuild
       docker exec \$(docker ps -qf label=com.docker.swarm.service.name=${STACK}_inventory | head -n 1) service projection recover
  3. Reconcile what happened after the backup: payments, refunds and notifications
     that left the system are not in the restored data. $previous still has it.
NEXT
    # Sessions, caches and idempotency answers belong to the data that left.
    if service_exists redis; then
        log "restarting Redis"
        docker service update --quiet --detach --force "${STACK}_redis" >/dev/null
        wait_service redis
    fi
}

"$command"
