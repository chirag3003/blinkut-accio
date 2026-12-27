#!/usr/bin/env bash
# Runs one data command of the running release against production:
#   admin.sh seed|restock|update-product [ARGS...]
# seed fills in missing rows only. Each runs once: read its log before a retry.
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

command=${1:-}
[[ $command =~ ^(seed|restock|update-product)$ ]] || die "usage: admin.sh seed|restock|update-product [ARGS...]"
shift
load_settings
require_swarm
lock
release=$(current_release)
[[ -n $release ]] || die "nothing has been released: run make bootstrap"
if [[ $command == seed ]]; then
    set -- "${SEED_ARGS[@]}" "$@" # The last of two equal flags counts.
fi
run_job "$release" "$command" "$@"
