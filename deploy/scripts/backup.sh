#!/usr/bin/env bash
# Takes one backup of the database (Flow 09 §9.8). It exits 0 only when a
# verified archive is in BACKUP_DIR and an encrypted copy of it was read back
# from the destination; its name is then the one line on standard output. Any
# failure exits non-zero and removes no older backup. Every run that gets the
# deployment lock adds a line to BACKUP_DIR/results.log: "TIME ok NAME" or
# "TIME failed STEP NAME". A script that holds the lock can call it.
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"
# shellcheck source=s3.sh
. "$(dirname "$0")/s3.sh"

load_settings
# shellcheck source=backup-lib.sh
. "$(dirname "$0")/backup-lib.sh"
require_swarm
lock
private_dir "$BACKUP_DIR"

name=blinkut-$(date -u +%Y%m%dT%H%M%SZ)-$(openssl rand -hex 2)
step=preflight
work=''
uploaded=''
complete=''

record() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >>"$BACKUP_DIR/results.log"; }

# remove_copy NAME takes a backup from the destination, its manifest first, so
# that no half of one counts.
remove_copy() { s3_delete "$1.manifest" && s3_delete "$1.dump.gpg"; }

finish() {
    local status=$?
    trap - EXIT
    trap '' INT TERM HUP
    [[ -z $work ]] || rm -rf "$work"
    if ((status != 0)); then
        if [[ -n $complete ]]; then
            record "failed $step $name"
            log "ERROR: $name is complete, but $step failed"
        else
            rm -f "$BACKUP_DIR/$name.dump" "$BACKUP_DIR/$name.manifest"
            if [[ -n $uploaded ]]; then
                remove_copy "$name" ||
                    log "what was uploaded of $name may remain: a later backup removes it"
            fi
            record "failed $step $name"
            log "ERROR: the backup failed at $step and no older backup was removed"
        fi
    fi
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

# --- Everything that can be refused before the database is read --------------

BACKUP_KEEP=${BACKUP_KEEP:-5}
[[ $BACKUP_KEEP =~ ^[1-9][0-9]*$ ]] || die "BACKUP_KEEP must be a positive number"
key=${BACKUP_PUBLIC_KEY_FILE:-}
[[ -n $key && -r $key ]] || die "BACKUP_PUBLIC_KEY_FILE must name the readable public key that backups are encrypted to"
# What is left of runs that were killed, which the lock shows are over.
rm -rf "$BACKUP_DIR"/.partial-* "$BACKUP_DIR"/.restore-*
work=$BACKUP_DIR/.partial-$name
mkdir "$work" "$work/gpg"
packets=$(gpg --homedir "$work/gpg" --batch --no-options --list-packets "$key" 2>/dev/null) ||
    die "$key is not an OpenPGP public key"
[[ $packets != *':secret '* ]] || die "$key holds a private key, which must never be on this host"
[[ $packets == *':public key packet:'* ]] || die "$key is not an OpenPGP public key"
# A key that cannot encrypt is found now, not after the dump.
encrypt() { gpg --homedir "$work/gpg" --batch --no-options --quiet --trust-model always --recipient-file "$key" --encrypt; }
encrypt </dev/null >/dev/null || die "nothing can be encrypted to $key"
load_s3
s3_list >/dev/null || die "cannot use the backup destination"
find_postgres
schemas=$(query "$POSTGRES_DB" "SELECT nspname FROM pg_namespace
    WHERE nspname !~ '^pg_' AND nspname NOT IN ('information_schema', 'public') ORDER BY 1")
for schema in "${SCHEMAS[@]}"; do
    grep -qx "$schema" <<<"$schemas" || die "the database has no schema $schema: it is not initialized"
done

# --- Dump and verify ---------------------------------------------------------

step=dump
log "dumping $POSTGRES_DB"
pg pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" --format=custom --lock-wait-timeout=60s >"$work/dump" ||
    die "pg_dump failed"

step=verification
verify_archive "$work/dump" || die "the archive cannot be read back"
contents=$(pg pg_restore --list <"$work/dump")
for schema in $schemas; do
    grep -q " SCHEMA - $schema " <<<"$contents" || die "the archive has no schema $schema"
done
for schema in "${SCHEMAS[@]}"; do
    grep -q " TABLE DATA public ${schema}_versions " <<<"$contents" || die "the archive has no migration history of $schema"
done
mv "$work/dump" "$BACKUP_DIR/$name.dump"

# --- Encrypted copy elsewhere ------------------------------------------------

step=encryption
encrypt <"$BACKUP_DIR/$name.dump" >"$work/dump.gpg" || die "encryption failed"
cat >"$work/manifest" <<MANIFEST
name=$name
created_at=$(date -u +%FT%TZ)
database=$POSTGRES_DB
release=$(current_release)
bytes=$(stat -c %s "$BACKUP_DIR/$name.dump")
sha256=$(sha256_of "$BACKUP_DIR/$name.dump")
encrypted_sha256=$(sha256_of "$work/dump.gpg")
MANIFEST

# upload NAME FILE stores it and reads it back.
upload() {
    s3_put "$1" "$2" || die "cannot upload $1"
    s3_get "$1" "$work/copy" || die "cannot read back $1"
    cmp -s "$2" "$work/copy" || die "the destination does not hold $1 as it was sent"
    rm "$work/copy"
}

step=upload
log "uploading $name"
uploaded=1
upload "$name.dump.gpg" "$work/dump.gpg"
upload "$name.manifest" "$work/manifest" # Marks the copy as complete.
mv "$work/manifest" "$BACKUP_DIR/$name.manifest"
complete=1

# --- Keep the latest five ----------------------------------------------------
#
# Only a backup with its manifest counts, and only now that this one is whole.

step=pruning
manifests=("$BACKUP_DIR"/blinkut-*.manifest)
for ((i = 0; i < ${#manifests[@]} - BACKUP_KEEP; i++)); do
    old=${manifests[i]%.manifest}
    [[ ${old##*/} == "$name" ]] || rm -f "$old.manifest" "$old.dump"
done
for dump in "$BACKUP_DIR"/blinkut-*.dump; do # Of a run killed before its manifest.
    [[ -e ${dump%.dump}.manifest ]] || rm -f "$dump"
done

remote=$(s3_list) || die "cannot list the destination"
good=$({ grep -xE "$BACKUP_NAME\\.manifest" <<<"$remote" || true; } | sed 's/\.manifest$//' | sort)
kept=$(tail -n "$BACKUP_KEEP" <<<"$good")
for old in $good; do
    if [[ $old != "$name" ]] && ! grep -qx "$old" <<<"$kept"; then
        remove_copy "$old" || die "cannot remove $old from the destination"
    fi
done
for archive in $({ grep -xE "$BACKUP_NAME\\.dump\\.gpg" <<<"$remote" || true; }); do
    old=${archive%.dump.gpg}
    if [[ $old < $name ]] && ! grep -qx "$old" <<<"$good"; then
        s3_delete "$archive" || die "cannot remove $archive from the destination"
    fi
done

record "ok $name"
log "backup $name is in $BACKUP_DIR and at the destination"
echo "$name"
