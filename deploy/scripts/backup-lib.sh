# shellcheck shell=bash
# shellcheck disable=SC2034 # Some variables are for the scripts that source this.
# Shared by backup.sh and restore.sh. Source it after lib.sh, with load_settings
# done. Backups hold customer data: everything written here is the owner's alone.
umask 077

SCHEMAS=(auth inventory checkout catalog notification)
BACKUP_NAME='blinkut-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{4}'
BACKUP_DIR=${BACKUP_DIR:-$STATE_DIR/backups}

# private_dir DIR creates DIR, or closes one that exists to everyone else.
private_dir() {
    mkdir -p "$1"
    chmod 700 "$1" || die "cannot restrict $1 to its owner"
}

# find_postgres sets POSTGRES, the running database container.
find_postgres() {
    POSTGRES=$(containers postgres | head -n 1) || die "there is no PostgreSQL service: run make bootstrap"
    [[ -n $POSTGRES ]] || die "PostgreSQL is not running"
}

# pg PROGRAM ARGS... runs a PostgreSQL client where the database is, so its
# version matches and the local socket needs no password.
pg() { docker exec -i "$POSTGRES" "$@"; }

# query DATABASE SQL [NAME=value...] prints the result. A value is used as
# :'NAME' in the SQL, which quotes it.
query() {
    local database=$1 sql=$2 name args=()
    shift 2
    for name in "$@"; do args+=(-v "$name"); done
    pg psql -XAtq -v ON_ERROR_STOP=1 "${args[@]}" -U "$POSTGRES_USER" -d "$database" <<<"$sql"
}

# verify_archive FILE reads the whole archive, so that a cut or damaged one
# fails here and not on the day it is needed.
verify_archive() { pg pg_restore -f /dev/null <"$1"; }

sha256_of() {
    local digest
    digest=$(sha256sum <"$1")
    echo "${digest%% *}"
}

# manifest_value FILE KEY
manifest_value() { sed -n "s/^$2=//p" "$1" | head -n 1; }
