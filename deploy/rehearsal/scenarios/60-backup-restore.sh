#!/usr/bin/env bash
# Backups to an S3-compatible store on the node, every way they can fail, a
# restore of the off-host copy to exactly the state at backup time, and the
# switch to it.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"
# shellcheck source=../../scripts/s3.sh
. "$ROOT/deploy/scripts/s3.sh"
# shellcheck source=../backup-store.sh
. "$(dirname "$0")/../backup-store.sh"

BACKUPS=$STATE_DIR/backups

# The operator's own machine keeps the private key.
start_backup_store
make_backup_key stranger
load_s3
PRIVATE=$WORK/operator-private.asc
key=$S3_KEY key_id=$S3_KEY_ID

# --- Stand-ins that fail on request and note their arguments -----------------

mkdir "$WORK/shim"
export SHIM_LOG=$WORK/arguments REAL_DOCKER REAL_CURL REAL_GPG
REAL_DOCKER=$(command -v docker) REAL_CURL=$(command -v curl) REAL_GPG=$(command -v gpg)
cat >"$WORK/shim/docker" <<'SHIM'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >>"$SHIM_LOG"
if [[ " $* " == *" pg_dump "* ]]; then
    [[ ${FAULT:-} != stopped ]] || { kill -TERM "$PPID"; exit 0; } # The operator's Ctrl-C, or a shutdown.
    [[ ${FAULT:-} != dump ]] || exit 1
    [[ ${FAULT:-} != cut ]] || { "$REAL_DOCKER" "$@" | head -c 20000; exit 0; }
fi
exec "$REAL_DOCKER" "$@"
SHIM
cat >"$WORK/shim/curl" <<'SHIM'
#!/usr/bin/env bash
printf 'curl %s\n' "$*" >>"$SHIM_LOG"
arguments=" $* " url=${!#}
case ${FAULT:-} in
manifest) [[ $arguments != *' --upload-file '* || $url != *.manifest ]] || exit 7 ;;
delete) [[ $arguments != *' --request DELETE '* ]] || { printf 500; exit 0; } ;;
readback)
    if [[ $arguments != *' --upload-file '* && $url == *.dump.gpg ]]; then
        "$REAL_CURL" "$@" || exit
        while [[ $1 != --output ]]; do shift; done
        echo damage >>"$2"
        exit 0
    fi
    ;;
esac
exec "$REAL_CURL" "$@"
SHIM
cat >"$WORK/shim/gpg" <<'SHIM'
#!/usr/bin/env bash
printf 'gpg %s\n' "$*" >>"$SHIM_LOG"
if [[ ${FAULT:-} == encrypt && " $* " == *' --encrypt '* ]]; then
    input=$(mktemp)
    cat >"$input"
    [[ ! -s $input ]] || { rm "$input"; exit 2; } # The dump, not the empty trial.
    exec "$REAL_GPG" "$@" <"$input"
fi
exec "$REAL_GPG" "$@"
SHIM
chmod +x "$WORK"/shim/*
faulty() { # FAULT COMMAND...
    local fault=$1
    shift
    FAULT=$fault PATH="$WORK/shim:$PATH" "$@"
}

# --- What there is -----------------------------------------------------------

local_backups() { (cd "$BACKUPS" 2>/dev/null && find . -type f -name 'blinkut-*' | sort | xargs); }
remote_backups() { s3_list | sort | xargs; }
all_backups() { echo "$(local_backups) / $(remote_backups)"; }
count() { grep -o "$1" <<<"$2" | wc -l; }
backup() { operator backup | tail -n 1; }

in_database() { # DATABASE SQL
    docker exec -i "$(containers postgres)" psql -XAtq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1" -c "$2"
}
# state_of DATABASE sums up the data that customers would miss.
state_of() {
    local table
    for table in auth.users auth.sessions inventory.stocks inventory.reservations checkout.orders \
        checkout.payment_attempts checkout.mock_payments notification.deliveries; do
        in_database "$1" "SELECT '$table', count(*), md5(coalesce(string_agg(t::text, ',' ORDER BY t::text), '')) FROM $table t"
    done
}
quiet() {
    [[ $(sql "SELECT (SELECT count(*) FROM checkout.sagas WHERE status <> 'COMPLETED')
        + (SELECT count(*) FROM notification.deliveries WHERE status <> 'DELIVERED')
        + (SELECT count(*) FROM checkout.orders o WHERE status = 'CONFIRMED'
            AND NOT EXISTS (SELECT 1 FROM notification.deliveries d WHERE d.order_id = o.id))") == 0 ]]
}
restored_databases() { sql "SELECT count(*) FROM pg_database WHERE datname LIKE '${POSTGRES_DB}\\_restore\\_%'"; }
latest_report() { find "$STATE_DIR/restores" -name '*.txt' | sort | tail -n 1; }

sign_in
customer=$TOKEN
buy "$customer"
earlier=$ORDER

# --- Refusals before anything is dumped --------------------------------------

log "a backup that cannot work is refused"
refused 'BACKUP_PUBLIC_KEY_FILE' with_settings BACKUP_PUBLIC_KEY_FILE= -- operator backup
refused 'holds a private key' with_settings BACKUP_PUBLIC_KEY_FILE="$PRIVATE" -- operator backup
refused 'not an OpenPGP public key' with_settings BACKUP_PUBLIC_KEY_FILE="$DEPLOY_ENV_FILE" -- operator backup
refused 'NoSuchBucket' operator backup
create_backup_bucket
refused 'did not answer' with_settings BACKUP_S3_ENDPOINT=http://127.0.0.1:1 -- operator backup
mv "$SECRETS_DIR/backup_s3_secret_access_key" "$WORK/held-key"
refused 'secret backup_s3_secret_access_key is missing' operator backup
(umask 077 && openssl rand -hex 20 >"$SECRETS_DIR/backup_s3_secret_access_key")
refused 'HTTP 403' operator backup
mv "$WORK/held-key" "$SECRETS_DIR/backup_s3_secret_access_key"
chmod 644 "$SECRETS_DIR/backup_s3_access_key_id"
refused 'others can read' operator backup
chmod 600 "$SECRETS_DIR/backup_s3_access_key_id"
refused 'another deployment command' flock "$STATE_DIR/deploy.lock" make -C "$CHECKOUT" backup
assert "nothing was kept" equal "$(all_backups)" " / "
assert "the failures are recorded" grep -q ' failed preflight ' "$BACKUPS/results.log"

# --- Five are kept, and a failure removes none -------------------------------

log "five backups"
first=$(backup)
for _ in 2 3 4 5; do
    sleep 1 # Names are ordered by their second.
    backup >/dev/null
done
five=$(all_backups)
assert "five local archives" equal "$(count '\.dump\b' "$(local_backups)")" 5
assert "five off-host copies" equal "$(count '\.dump\.gpg' "$(remote_backups)")" 5
assert "the directory is the owner's alone" equal "$(stat -c %a "$BACKUPS")" 700
assert "and so is every file in it" equal "$(find "$BACKUPS" -type f ! -perm 600)" ""

for fault in stopped:dump dump:dump cut:verification encrypt:encryption readback:upload manifest:upload; do
    log "a backup fails at ${fault#*:} (${fault%:*})"
    refused "the backup failed at ${fault#*:}" faulty "${fault%:*}" operator backup
    assert "no backup was added or removed" equal "$(all_backups)" "$five"
done

sleep 1
sixth=$(backup)
assert "the oldest made room" equal "$(count "$first" "$(all_backups)")" 0
assert "five again" equal "$(count '\.dump\b' "$(local_backups)") $(count '\.dump\.gpg' "$(remote_backups)")" "5 5"

log "the destination refuses to delete"
sleep 1
refused 'is complete, but pruning failed' faulty delete operator backup
assert "the new copy is there and no old one went" equal "$(count '\.dump\.gpg' "$(remote_backups)")" 6
assert "the sixth is still off-host" equal "$(count "$sixth" "$(remote_backups)")" 2

log "a script that holds the deployment lock takes a backup"
sleep 1
held=$(
    exec 9>"$STATE_DIR/deploy.lock"
    flock -n 9
    "$CHECKOUT/deploy/scripts/backup.sh" 2>>"$OUTPUT"
)
assert "it prints the name and nothing else" grep -qxE 'blinkut-[0-9TZ]+-[0-9a-f]{4}' <<<"$held"
assert "the surplus off-host copy is gone" equal "$(count '\.dump\.gpg' "$(remote_backups)")" 5

# --- The state to get back ---------------------------------------------------

wait_until 90 "every order to be settled" quiet
# A checkout in flight: Checkout saves its order before Inventory has said that
# the Reservation exists. A backup taken then is a good one.
sql "INSERT INTO checkout.orders (id, user_id, reservation_id, status)
    VALUES (gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 'PROCESSING')" >/dev/null
name=$(backup)
at_backup=$(state_of "$POSTGRES_DB")
assert "the record names it" grep -q " ok $name\$" "$BACKUPS/results.log"
buy "$customer"
later=$ORDER
wait_until 90 "every order to be settled" quiet
now=$(state_of "$POSTGRES_DB")
assert "more was ordered since" test "$now" != "$at_backup"
rm "$BACKUPS/$name.dump" # Only the off-host copy will do.

# --- Archives that must not be restored --------------------------------------

log "a wrong key, no key, an unreachable or damaged copy"
s3_get "$name.dump.gpg" "$WORK/copy.dump.gpg"
assert "the off-host copy is not readable without the key" test "$(head -c 5 "$WORK/copy.dump.gpg")" != PGDMP
refused 'wrong key' operator restore BACKUP="$name" BACKUP_KEY_FILE="$WORK/stranger-private.asc"
refused 'not a private key' operator restore BACKUP="$name" </dev/null
refused 'neither a file nor the name' operator restore BACKUP=nothing
refused 'did not answer' with_settings BACKUP_S3_ENDPOINT=http://127.0.0.1:1 -- operator restore BACKUP="$name"
echo damage | cat "$WORK/copy.dump.gpg" - >"$WORK/damaged"
s3_put "$name.dump.gpg" "$WORK/damaged"
refused 'not what was uploaded' operator restore BACKUP="$name" BACKUP_KEY_FILE="$PRIVATE"
s3_put "$name.dump.gpg" "$WORK/copy.dump.gpg"
head -c 3000 "$WORK/copy.dump.gpg" >"$WORK/cut.dump.gpg"
refused 'cannot decrypt' operator restore BACKUP="$WORK/cut.dump.gpg" BACKUP_KEY_FILE="$PRIVATE"
cp "$BACKUPS/$held.dump" "$BACKUPS/$held.manifest" "$WORK/"
head -c 20000 "$WORK/$held.dump" >"$WORK/cut.dump"
refused 'it cannot be read' operator restore BACKUP="$WORK/cut.dump"
echo damage >>"$WORK/$held.dump"
refused 'not the dump that was taken' operator restore BACKUP="$WORK/$held.dump"
assert "no database came of any of these" equal "$(restored_databases)" 0
assert "each attempt is recorded as failed" grep -q '^result|fail|' "$(latest_report)"

# --- Data that must not pass -------------------------------------------------

# bad_dump SQL UNDO takes a dump of the live database while SQL has spoilt it.
bad_dump() {
    sql "$1" >/dev/null
    docker exec "$(containers postgres)" pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc >"$WORK/bad.dump"
    sql "$2" >/dev/null
}
rejected() { # CHECK
    local database
    refused 'did not pass' operator restore BACKUP="$WORK/bad.dump"
    assert "the report fails $1" grep -q "^$1|fail|" "$(latest_report)"
    database=$(sql "SELECT max(datname) FROM pg_database WHERE datname LIKE '${POSTGRES_DB}\\_restore\\_%'")
    refused 'did not pass its checks' operator restore-switch DATABASE="$database"
    sql "DROP DATABASE \"$database\"" >/dev/null
    sleep 1 # Restored databases are named by the second.
}

log "a role is missing"
bad_dump "CREATE ROLE departed; ALTER TABLE auth.users OWNER TO departed" \
    "ALTER TABLE auth.users OWNER TO \"$POSTGRES_USER\"; DROP ROLE departed"
refused 'role departed does not exist' operator restore BACKUP="$WORK/bad.dump"
assert "nothing was loaded" equal "$(restored_databases)" 0

log "stock that does not add up, a broken history, an order without its Reservation, a projection ahead"
row=$(sql "SELECT format('store_id = %L AND product_id = %L', store_id, product_id) FROM inventory.stocks WHERE available > 0 LIMIT 1")
bad_dump "UPDATE inventory.stocks SET available = available - 1, reserved = reserved + 1 WHERE $row" \
    "UPDATE inventory.stocks SET available = available + 1, reserved = reserved - 1 WHERE $row"
rejected 'stock invariants'
bad_dump "UPDATE public.inventory_versions SET version_id = 999 WHERE version_id = 3" \
    "UPDATE public.inventory_versions SET version_id = 3 WHERE version_id = 999"
rejected 'migrations of inventory'
reservation=$(sql "SELECT reservation_id FROM checkout.orders WHERE id = '$earlier'")
bad_dump "UPDATE checkout.orders SET reservation_id = gen_random_uuid() WHERE id = '$earlier'" \
    "UPDATE checkout.orders SET reservation_id = '$reservation' WHERE id = '$earlier'"
rejected 'order reservations'
bad_dump "UPDATE catalog.inventory_projection SET version = version + 1000" \
    "UPDATE catalog.inventory_projection SET version = version - 1000"
rejected 'event checkpoints'

# --- The restore -------------------------------------------------------------

log "the off-host copy, with the key on standard input"
restored=$(faulty none operator restore BACKUP="$name" <"$PRIVATE" | tail -n 1)
report=$(latest_report)
assert "it passed" grep -q '^result|ok|' "$report"
for check in integrity roles 'stock invariants' 'order reservations' 'event checkpoints' \
    'migrations of auth' 'migrations of inventory' 'migrations of checkout' 'migrations of catalog' 'migrations of notification'; do
    assert "$check was checked" grep -q "^$check|ok|" "$report"
done
assert "pending payments were counted" grep -q '^pending payments|info|attempts=' "$report"
assert "event checkpoints were recorded" grep -q '^checkpoint|info|' "$report"
assert "exactly the state at backup time" equal "$(state_of "$restored")" "$at_backup"
assert "the live database is untouched" equal "$(state_of "$POSTGRES_DB")" "$now"
assert "no key or plain dump is left" equal \
    "$(find "$BACKUPS" /dev/shm -maxdepth 1 \( -name '.restore-*' -o -name 'blinkut-key.*' \) 2>/dev/null)" ""

# --- The switch --------------------------------------------------------------

log "moving traffic is refused while anything writes"
refused 'writers are running: catalog' operator restore-switch DATABASE="$restored"
refused 'is not a restored database' operator restore-switch DATABASE="$POSTGRES_DB"
for service in "${APP_SERVICES[@]}"; do
    docker service scale --detach=false "${STACK}_$service=0" >/dev/null
done
stopped() { [[ -z $(docker ps -q --filter "label=com.docker.swarm.service.name=${STACK}_$1") ]]; }
for service in "${APP_SERVICES[@]}"; do
    wait_until 120 "$service to stop" stopped "$service"
done
docker exec -d "$(containers postgres)" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c 'SELECT pg_sleep(600)'
session_open() { [[ $(sql "SELECT count(*) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(600)'") != 0 ]]; }
wait_until 30 "a session of the application's role" session_open
refused 'writers are running: 1 sessions' operator restore-switch DATABASE="$restored"
sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(600)'" >/dev/null
assert "nothing has moved" equal "$(state_of "$POSTGRES_DB")" "$now"

log "a switch that cannot rename leaves the live database as it was"
docker exec -d "$(containers postgres)" psql -U "$POSTGRES_USER" -d "$restored" -c 'SELECT pg_sleep(600)'
wait_until 30 "a session in the restored database" session_open
refused 'being accessed by other users' operator restore-switch DATABASE="$restored"
assert "nothing has moved" equal "$(state_of "$POSTGRES_DB")" "$now"
sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(600)'" >/dev/null

operator restore-switch DATABASE="$restored"
assert "the restored data is live" equal "$(state_of "$POSTGRES_DB")" "$at_backup"
previous=$(sql "SELECT datname FROM pg_database WHERE datname LIKE '${POSTGRES_DB}\\_before\\_%'")
assert "the database from before is kept" equal "$(state_of "$previous")" "$now"

log "the documented steps after a switch"
assert "bootstrap starts the services and does not seed" grep -q 'already seeded' <<<"$(operator bootstrap)"
for service in catalog:rebuild inventory:recover; do
    wait_service "${service%:*}"
    docker exec "$(containers "${service%:*}" | head -n 1)" service projection "${service#*:}"
done
assert_healthy
assert "the earlier order is there" answers 200 GET "/api/orders/$earlier" "$customer"
assert "the later one is not" answers 404 GET "/api/orders/$later" "$customer"
sign_in
buy "$TOKEN"
sql "DROP DATABASE \"$previous\"" >/dev/null

# --- Nothing secret was shown or passed as an argument -----------------------

log "a full backup under watch"
faulty none operator backup >/dev/null
{
    printf '%s\n' "$key" "$key_id"
    cat "$SECRETS_DIR"/postgres_password
    sed -n '/^-----/!p' "$PRIVATE" | grep .
} >"$WORK/forbidden"
assert "the stand-ins saw the commands" grep -q '^curl .*--config -' "$SHIM_LOG"
assert "no credential or key was an argument" equal "$(grep -cFf "$WORK/forbidden" "$SHIM_LOG")" 0
assert "none was printed or recorded" equal \
    "$(cat "$OUTPUT" "$BACKUPS/results.log" "$STATE_DIR"/restores/* | grep -cFf "$WORK/forbidden")" 0
docker rm -f rehearsal-s3 >/dev/null
assert_healthy
