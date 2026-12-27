#!/usr/bin/env bash
# The exercise commands: the audit, a slow Inventory that recovers when the
# command is interrupted, and a killed stock consumer.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

read -r store product < <(sql "SELECT store_id || ' ' || product_id FROM inventory.stocks ORDER BY 1, product_id LIMIT 1")
make -s -C "$CHECKOUT" prod-audit ARGS="-pair $store/$product" >"$WORK/audit.json"
assert "the audit printed the pair as JSON" equal "$(jq '.inventory.pairs | length' "$WORK/audit.json")" 1

sign_in
# Job control, so that the command has a process group to interrupt.
set -m
make -C "$CHECKOUT" fault-slow-inventory SECONDS=60 >"$WORK/fault.log" 2>&1 &
fault=$!
set +m
slow() { http GET /api/cart "$TOKEN" && [[ $STATUS != 200 ]]; }
wait_until 50 "callers of Inventory to give up" slow
# Not INT: run.sh starts scenarios in the background, where it stays ignored.
kill -TERM -- "-$fault"
wait "$fault" || true
# The command holds the lock until it has removed the delay.
wait_until 30 "the interrupted command to end" flock -n "$STATE_DIR/deploy.lock" true
wait_until 60 "the cart to answer again" answers 200 GET /api/cart "$TOKEN"

touch "$WORK/restocking"
while [[ -e $WORK/restocking ]]; do
    run_job "$(current_release)" restock -store "$store" -product "$product" -qty 1 >/dev/null
done &
restocking=$!
operator fault-kill-consumer | tee "$WORK/timeline" >&2
rm "$WORK/restocking"
wait "$restocking"
assert "stock matched again" grep -q 'projected stock equals Inventory again' "$WORK/timeline"
assert_healthy
