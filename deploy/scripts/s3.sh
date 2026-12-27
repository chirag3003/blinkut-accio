# shellcheck shell=bash
# The off-host backup destination: any S3-compatible store, spoken to by curl.
# Source it after lib.sh. The access key reaches curl on standard input only, and
# nothing that the store answers is printed but its error code, because an error
# answer repeats the key ID.

EMPTY_SHA256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855

s3_credential() {
    local file=$SECRETS_DIR/$1 value
    [[ -e $file ]] || die "secret $1 is missing: put it in $file"
    [[ -z $(find -L "$file" -perm /077) ]] || die "others can read $file: chmod 600 it"
    value=$(<"$file") || die "cannot read $file"
    [[ $value =~ ^[A-Za-z0-9/+=._-]+$ ]] || die "$file does not hold an access key"
    printf '%s' "$value"
}

load_s3() {
    BACKUP_S3_REGION=${BACKUP_S3_REGION:-us-east-1}
    BACKUP_S3_PREFIX=${BACKUP_S3_PREFIX:-blinkut/${ENVIRONMENT:-production}}
    BACKUP_TIMEOUT=${BACKUP_TIMEOUT:-900}
    BACKUP_CONNECT_TIMEOUT=${BACKUP_CONNECT_TIMEOUT:-10}
    [[ ${BACKUP_S3_ENDPOINT:-} =~ ^https?://[^/@[:space:]]+/?$ ]] ||
        die "BACKUP_S3_ENDPOINT must be set to http(s)://host[:port], without a path or credentials"
    [[ ${BACKUP_S3_BUCKET:-} =~ ^[a-z0-9][a-z0-9.-]+$ ]] || die "BACKUP_S3_BUCKET must name a bucket"
    [[ $BACKUP_S3_PREFIX =~ ^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$ ]] ||
        die "BACKUP_S3_PREFIX may hold only letters, digits, . _ - and single slashes between them"
    S3_KEY_ID=$(s3_credential backup_s3_access_key_id)
    S3_KEY=$(s3_credential backup_s3_secret_access_key)
}

# s3_request PATH SHA256 OUTPUT [CURL_ARGS...] sends one signed request. SHA256
# is of the body, which the store checks. OUTPUT receives the answer.
s3_request() {
    local path=$1 digest=$2 output=$3 status code result=0
    shift 3
    status=$(printf 'user = "%s:%s"\n' "$S3_KEY_ID" "$S3_KEY" | curl -q --config - --silent --show-error \
        --aws-sigv4 "aws:amz:$BACKUP_S3_REGION:s3" --header "x-amz-content-sha256: $digest" \
        --connect-timeout "$BACKUP_CONNECT_TIMEOUT" --max-time "$BACKUP_TIMEOUT" --retry 2 \
        --output "$output" --write-out '%{http_code}' "$@" \
        "${BACKUP_S3_ENDPOINT%/}/$BACKUP_S3_BUCKET$path") || result=$?
    if ((result != 0)); then
        log "the backup destination did not answer (curl exit $result)"
        return 1
    fi
    if [[ $status != 2* ]]; then
        code=$(sed -n 's/.*<Code>\([A-Za-z0-9]*\)<\/Code>.*/\1/p' "$output" 2>/dev/null | head -n 1)
        log "the backup destination refused: HTTP $status $code"
        return 1
    fi
}

# s3_call PATH [CURL_ARGS...] is a request without a body whose answer is printed.
s3_call() {
    local path=$1 answer result=0
    shift
    answer=$(mktemp)
    s3_request "$path" "$EMPTY_SHA256" "$answer" "$@" || result=$?
    ((result != 0)) || cat "$answer"
    rm -f "$answer"
    return "$result"
}

# The names below are relative to BACKUP_S3_PREFIX.
s3_put() { # NAME FILE
    local digest answer result=0
    digest=$(sha256sum <"$2")
    answer=$(mktemp)
    s3_request "/$BACKUP_S3_PREFIX/$1" "${digest%% *}" "$answer" --upload-file "$2" || result=$?
    rm -f "$answer"
    return "$result"
}

s3_get() { s3_request "/$BACKUP_S3_PREFIX/$1" "$EMPTY_SHA256" "$2"; } # NAME FILE

s3_delete() { s3_call "/$BACKUP_S3_PREFIX/$1" --request DELETE >/dev/null; } # NAME

# s3_list prints every name under the prefix.
s3_list() {
    local answer
    answer=$(s3_call "?list-type=2&prefix=${BACKUP_S3_PREFIX//\//%2F}%2F") || return 1
    # A list cut short would hide the newest backups from the pruning.
    if [[ $answer == *'<IsTruncated>true'* ]]; then
        log "more than 1000 objects under $BACKUP_S3_PREFIX: remove the surplus"
        return 1
    fi
    [[ $answer == *'<ListBucketResult'* ]] || {
        log "the backup destination did not list its objects"
        return 1
    }
    { grep -oE '<Key>[^<]+</Key>' <<<"$answer" || true; } | sed "s|^<Key>$BACKUP_S3_PREFIX/||; s|</Key>\$||"
}
