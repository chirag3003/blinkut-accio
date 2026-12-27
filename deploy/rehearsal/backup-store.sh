# shellcheck shell=bash
# shellcheck disable=SC2034 # Some variables are for the scenarios.
# For a scenario that needs make backup to work, on its own or before a release:
# source it after lib.sh and call start_backup_store.

S3_IMAGE=versity/versitygw:v1.12.0@sha256:6c597c8e9f7aa4ea25ebc1c414349949d1b385a08eac84705e1ec2a876bb8158

# start_backup_store starts an empty S3-compatible store on the node, without the
# bucket, and writes the access key and the backup settings. The operator's key
# pair is $WORK/operator-public.asc and -private.asc, outside the deployment.
start_backup_store() {
    local address
    if [[ ! -e $WORK/operator-private.asc ]]; then
        make_backup_key operator
    fi
    S3_KEY_ID=$(openssl rand -hex 10)
    S3_KEY=$(openssl rand -hex 20)
    (
        umask 077
        echo "$S3_KEY_ID" >"$SECRETS_DIR/backup_s3_access_key_id"
        echo "$S3_KEY" >"$SECRETS_DIR/backup_s3_secret_access_key"
    )
    docker rm -f rehearsal-s3 >/dev/null 2>&1 || true
    ROOT_ACCESS_KEY=$S3_KEY_ID ROOT_SECRET_KEY=$S3_KEY docker run --quiet -d --name rehearsal-s3 -p 7070:7070 \
        -e ROOT_ACCESS_KEY -e ROOT_SECRET_KEY "$S3_IMAGE" posix /tmp >/dev/null
    address=$(DOCKER_HOST=$HOST_DOCKER_HOST docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$NODE")
    cat >>"$DEPLOY_ENV_FILE" <<SETTINGS
BACKUP_S3_ENDPOINT=http://$address:7070
BACKUP_S3_BUCKET=blinkut-backups
BACKUP_S3_PREFIX=rehearsal
BACKUP_CONNECT_TIMEOUT=3
BACKUP_PUBLIC_KEY_FILE=$WORK/operator-public.asc
SETTINGS
    load_settings
    wait_until 60 "the object store" curl -s -o /dev/null "$BACKUP_S3_ENDPOINT"
}

# create_backup_bucket, once after start_backup_store.
create_backup_bucket() {
    (
        # shellcheck source=../scripts/s3.sh
        . "$ROOT/deploy/scripts/s3.sh"
        load_s3
        s3_call "" --request PUT >/dev/null
    )
}

# make_backup_key NAME writes $WORK/NAME-public.asc and NAME-private.asc.
make_backup_key() {
    local home=$WORK/$1
    mkdir -m 700 "$home"
    gpg --homedir "$home" --batch --quiet --pinentry-mode loopback --passphrase '' \
        --quick-generate-key blinkut-backup default default never 2>/dev/null
    gpg --homedir "$home" --armor --export >"$home-public.asc"
    gpg --homedir "$home" --batch --pinentry-mode loopback --passphrase '' --armor --export-secret-keys >"$home-private.asc"
    gpgconf --homedir "$home" --kill all
}
