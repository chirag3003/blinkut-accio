#!/usr/bin/env bash
# The operator's data commands: seed missing rows, restock, update a product.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

units() { sql "SELECT total_stocked FROM inventory.stocks WHERE store_id = '$1' AND product_id = '$2'"; }

read -r store product < <(sql "SELECT store_id || ' ' || product_id FROM inventory.stocks ORDER BY 1 LIMIT 1")
before=$(units "$store" "$product")
operator prod-restock ARGS="-store $store -product $product -qty 7"
assert "7 units were added once" equal "$(units "$store" "$product")" $((before + 7))
refused 'may have done part of its work' operator prod-restock ARGS="-store no-such-store -product $product -qty 7"

total=$(sql 'SELECT sum(total_stocked) FROM inventory.stocks')
operator prod-seed ARGS="-stores 501 -units 50100"
assert "one missing store was seeded, and no existing row changed" equal \
    "$(sql 'SELECT (SELECT count(*) FROM catalog.stores), sum(total_stocked) FROM inventory.stocks')" "501|$((total + 100))"

operator prod-update-product ARGS="-product $product -name 'Rehearsed product' -price 1"
wait_projections
http GET "/api/products/$product"
assert "customers see the new name and price" equal "$(jq -r '"\(.name) \(.selling_price)"' <<<"$BODY")" "Rehearsed product 1"
assert "each job left its log" equal "$(find "$STATE_DIR/logs" -name '*-restock.log' | wc -l)" 2
assert_healthy
