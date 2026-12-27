#!/usr/bin/env bash
# Rehearses the operator commands against a throwaway Swarm inside one container.
#   run.sh [SCENARIO...]    names without their number; default: all of them
# bootstrap always runs, because the others share the system it leaves behind.
# This machine's own Docker runs that container and nothing else. One volume
# with images and build cache stays for the next run (make rehearse-clean).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
node_image=docker:29.10.2-dind@sha256:2e5afaf0dca61bfd7da2939d4d446772b9fdcd2f9da0d18a4613d4a454dfb30c
node=blinkut-rehearsal-$$
cache=blinkut-rehearsal-docker

say() { printf '\n=== %s\n' "$*" >&2; }
fail() {
    say "FAILED: $*"
    exit 1
}

scenarios=()
for file in "$here"/scenarios/*.sh; do
    name=$(basename "$file" .sh)
    if (($# == 0)) || [[ $name == *-bootstrap || " $* " == *" ${name#*-} "* ]]; then
        scenarios+=("$name")
    fi
done
for name in "$@"; do
    [[ "${scenarios[*]} " == *"-$name "* ]] || fail "no scenario named $name"
done

# Two Docker daemons must never share the cache volume.
exec 8>"${XDG_CACHE_HOME:-$HOME/.cache}/blinkut-rehearsal.lock"
flock -n 8 || fail "another rehearsal is running"

# What a killed run left behind. The lock proves that nobody uses it.
for old in /tmp/blinkut-rehearsal.*/scenario.pid; do
    # The number may belong to something else by now.
    if [[ -e $old ]] && ps -o args= -p "$(<"$old")" | grep -qF "${old%/*}/"; then
        kill -KILL -- "-$(<"$old")"
    fi
done
docker ps -aq --filter label=blinkut.rehearsal | xargs -r docker rm -fv >/dev/null
rm -rf /tmp/blinkut-rehearsal.*

work=$(mktemp -d /tmp/blinkut-rehearsal.XXXXXX)
scenario_pid=
cleanup() {
    local status=$?
    trap - EXIT
    trap '' INT TERM HUP
    if [[ -n $scenario_pid ]]; then
        kill -TERM -- "-$scenario_pid" 2>/dev/null || true
    fi
    docker rm -fv "$node" >/dev/null 2>&1 || true
    rm -rf "$work"
    ((status == 0)) || say "the rehearsal did not finish (exit $status); everything it started is gone"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

revision=$(git -C "$root" rev-parse HEAD)
[[ -z $(git -C "$root" status --porcelain) ]] ||
    say "WARNING: only the commit $revision is rehearsed, not the uncommitted changes"
git clone --quiet --no-hardlinks "$root" "$work/checkout"
git -C "$work/checkout" checkout --quiet --detach "$revision"

mkdir -m 700 "$work/state" "$work/state/secrets"
mkdir "$work/run"
{
    cat "$here/settings.env"
    echo "STATE_DIR=$work/state"
} >"$work/deploy.env"
(
    umask 077
    cd "$work/state/secrets"
    for name in postgres_password redis_password rabbitmq_password signoz_ingestion_key otp_hmac_secret payment_webhook_secret \
        internal_secret_gateway internal_secret_inventory internal_secret_checkout internal_secret_catalog; do
        openssl rand -hex 32 >"$name"
    done
    openssl genpkey -quiet -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out jwt_signing_key
)

say "starting the node"
docker run --quiet -d --privileged --name "$node" --hostname node --label blinkut.rehearsal \
    --memory "${REHEARSAL_MEMORY:-3g}" -e DOCKER_TLS_CERTDIR= \
    -v "$cache:/var/lib/docker" -v "$work/run:/run/blinkut" "$node_image" \
    dockerd --host unix:///run/blinkut/docker.sock --group "$(id -g)" >/dev/null

# For the scenarios. HOST_DOCKER_HOST is this machine's own daemon.
export HOST_DOCKER_HOST=${DOCKER_HOST:-} NODE=$node WORK=$work CHECKOUT=$work/checkout
export DEPLOY_ENV_FILE=$work/deploy.env
unset DOCKER_CONTEXT
nested() { DOCKER_HOST=unix://$work/run/docker.sock docker "$@"; }

deadline=$((SECONDS + 60))
until nested info >/dev/null 2>&1; do
    ((SECONDS < deadline)) || { docker logs --tail 30 "$node" >&2; fail "the node's Docker did not start"; }
    sleep 0.5
done
# The cache may hold an earlier run's Swarm. Only its images are wanted.
nested swarm leave --force >/dev/null 2>&1 || true
nested ps -aq | xargs -r env DOCKER_HOST="unix://$work/run/docker.sock" docker rm -fv >/dev/null
nested volume prune -af >/dev/null
nested network prune -f >/dev/null
nested images --format '{{.Repository}}:{{.Tag}}' 'blinkut-*' | { grep -v ":${revision:0:12}\$" || true; } |
    xargs -r env DOCKER_HOST="unix://$work/run/docker.sock" docker rmi -f >/dev/null
nested builder prune -f --max-used-space 5gb >/dev/null
nested swarm init --advertise-addr 127.0.0.1 >/dev/null

started=$SECONDS
for name in "${scenarios[@]}"; do
    say "$name"
    begun=$SECONDS
    # In the background, so that an interruption is handled at once.
    DOCKER_HOST=unix://$work/run/docker.sock setsid "$work/checkout/deploy/rehearsal/scenarios/$name.sh" 8>&- &
    scenario_pid=$!
    echo "$scenario_pid" >"$work/scenario.pid"
    wait "$scenario_pid" || fail "$name after $((SECONDS - begun))s"
    scenario_pid=
    say "$name passed in $((SECONDS - begun))s"
done
say "rehearsal of ${revision:0:12} passed: ${#scenarios[@]} scenarios in $((SECONDS - started))s"
