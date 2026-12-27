"""Audits stock invariants for pairs with releases, expiry, sales and intentional restocks (Flow 10 §10.4)."""

from collections import Counter

# Stock movements that a reservation has made to reach its state.
MOVES = {"ACTIVE": 1, "PAYMENT_PENDING": 1, "CONFIRMED": 2, "RELEASED": 2, "EXPIRED": 2}


def audit_flow(checks, evidence, role, *, fresh=True, restocked=0):
    """For a pair whose reservations are sold, released, expired or intentionally restocked.

    Customers release with an answered DELETE, which the records carry as
    "releases". Returns the figures for the report; None marks a missing result.
    """
    pair = evidence.pairs.get(role)
    if not checks.confirm(f"{role}: fixture recorded", pair is not None):
        return {}
    told = evidence.acknowledged(role)
    released = {a["releases"] for a in evidence.of("attempt", role=role, ruling="accept") if a.get("releases")}
    opening = evidence.audited("opening", pair)
    closing = evidence.audited("closing", pair)
    restock_facts = [f for f in evidence.of("fact", name="restock", role=role)
                     if isinstance(f.get("value"), int) and f["value"] >= 0]
    added = restocked + sum(f["value"] for f in restock_facts)
    restock_ops = (1 if restocked > 0 else 0) + len(restock_facts)

    opening_row = opening["stock"] if opening else None
    opening_held = {r["id"]: r for r in opening["reservations"]} if opening else {}
    opening_total = pair["stock"] if fresh else (opening_row["total_stocked"] if opening_row else pair["stock"])
    expected_total = opening_total + added

    row = closing["stock"] if closing else None
    held = {r["id"]: r for r in closing["reservations"]} if closing else {}
    # What customers may still believe to be theirs, plus pre-existing units on a non-fresh pair.
    promised = sum(pair["qty"] for r in told if r not in released and held.get(r, {}).get("status") != "EXPIRED")
    carried = sum(r["qty"] for rid, r in held.items()
                  if rid in opening_held and rid not in told and r["status"] in ("ACTIVE", "PAYMENT_PENDING", "CONFIRMED"))
    total_promised = promised + carried
    facts = {
        "opening_units": expected_total, "acknowledged_units": total_promised,
        "client_excess": max(0, total_promised - expected_total),
        "live_units": None, "confirmed_units": None, "database_excess": None, "oversell_units": None,
    }
    checks.require(f"{role}: no excess told to customers", facts["client_excess"] == 0,
                   f"{total_promised} units promised of {expected_total}")

    if checks.confirm(f"{role}: opening stock read", opening is not None):
        if fresh:
            checks.require(f"{role}: opened untouched", _untouched(opening, pair["stock"]), f"stock row {opening['stock']}")
        elif checks.require(f"{role}: opening stock row exists", opening_row is not None):
            _snapshot_invariants(checks, f"{role}: opening stock invariants hold", opening, opening_total)

    if not checks.confirm(f"{role}: closing audit", closing is not None, "" if closing else "no closing audit"):
        return facts
    if not checks.require(f"{role}: stock row exists", row is not None,
                          "" if row else "does the audit read the database behind HOST?"):
        return facts

    units = closing["live_units"] + closing["confirmed_units"]
    facts |= {"live_units": closing["live_units"], "confirmed_units": closing["confirmed_units"],
              "database_excess": max(0, units - expected_total)}
    facts["oversell_units"] = max(facts["client_excess"], facts["database_excess"])
    checks.require(f"{role}: no excess in the database", facts["database_excess"] == 0, f"{units} units held of {expected_total}")
    _snapshot_invariants(checks, f"{role}: stock invariants hold", closing, expected_total)

    if opening_row and all(r["status"] in MOVES for r in held.values()) and all(r["status"] in MOVES for r in opening_held.values()):
        made = row["version"] - opening_row["version"]
        due = sum(MOVES[r["status"]] for r in held.values()) - sum(MOVES[r["status"]] for r in opening_held.values()) + restock_ops
        checks.require(f"{role}: no unexpected mutation", made == due,
                       "" if made == due else f"{made} stock movements, not {due}")

    kept = sorted(r for r in released if held.get(r, {}).get("status") not in ("RELEASED", "EXPIRED"))
    checks.require(f"{role}: released reservations stayed released", not kept, some(kept))
    wrong = [r for r, customers in told.items() if r not in held or customers != {held[r]["user_id"]}
             or held[r]["qty"] != pair["qty"]]
    checks.require(f"{role}: reservations match by ID", not wrong, some(wrong))

    untold = sorted(set(held) - set(told) - set(opening_held))
    could_not = unanswered(evidence)
    lost = [r for r in untold if could_not(held[r]["user_id"])]
    checks.require(f"{role}: every reservation was told to its customer", len(lost) == len(untold),
                   some([r for r in untold if r not in lost]))
    checks.confirm(f"{role}: every reservation was answered", not lost, some(lost))

    live_owners = Counter(r["user_id"] for r in held.values() if r["status"] in ("ACTIVE", "PAYMENT_PENDING"))
    multi_live = sorted(f"{owner} ({n})" for owner, n in live_owners.items() if n > 1)
    checks.require(f"{role}: at most one live reservation per customer", not multi_live, some(multi_live))

    _check_confirmed_orders(checks, evidence, role, held)
    return facts


def sum_sales(pairs):
    """Sums per-pair sales figures; None marks a figure that any pair lacks."""
    names = dict.fromkeys(name for pair in pairs for name in pair)
    return {name: None if any(p.get(name) is None for p in pairs) else sum(p[name] for p in pairs) for name in names}


def unanswered(evidence):
    """Whether a customer may have done something without learning of it: a
    request got no definite answer, or a journey was cut off before it."""
    silent = {a["customer"] for a in evidence.of("attempt", ruling="replay")}
    cut_off = any(f["value"] for f in evidence.of("fact", name="unfinished_journeys"))
    return lambda customer: cut_off or customer in silent


def some(found):
    return f"{found[0]} and {len(found) - 1} more" if len(found) > 1 else "".join(found)


def _untouched(found, stock):
    row = found["stock"]
    return bool(row) and not found["reservations"] and (
        row["total_stocked"], row["available"], row["reserved"], row["sold"]) == (stock, stock, 0, 0)


def _snapshot_invariants(checks, name, snapshot, expected_total):
    row = snapshot["stock"]
    listed = Counter()
    bad_rows = []
    for r in snapshot["reservations"]:
        if r.get("status") not in MOVES or r.get("qty", 0) <= 0:
            bad_rows.append(f"{r.get('id')}:{r.get('status')}:{r.get('qty')}")
        else:
            listed[r["status"]] += r["qty"]
    counters = (row["available"], row["reserved"], row["sold"])
    wrong = [what for what, holds in {
        "a counter is negative": min(counters) >= 0 and row["total_stocked"] >= 0,
        "the counters do not add up": sum(counters) == row["total_stocked"],
        "the total is not the expected stock": row["total_stocked"] == expected_total,
        "live units differ from reserved": snapshot["live_units"] == row["reserved"],
        "confirmed units differ from sold": snapshot["confirmed_units"] == row["sold"],
        "the listed reservations differ from the sums":
            (listed["ACTIVE"] + listed["PAYMENT_PENDING"], listed["CONFIRMED"])
            == (snapshot["live_units"], snapshot["confirmed_units"]),
        "unknown reservation state or quantity": not bad_rows,
    }.items() if not holds]
    checks.require(name, not wrong, "; ".join(wrong + [f"stock row {row}"] if wrong else []))


def _check_confirmed_orders(checks, evidence, role, held):
    order_issues, seen_orders = [], set()
    for r in held.values():
        if r["status"] != "CONFIRMED":
            continue
        oid = r.get("order_id")
        if not oid:
            order_issues.append(f"{r['id']} has no order_id")
        elif oid in seen_orders:
            order_issues.append(f"duplicate order_id {oid}")
        else:
            seen_orders.add(oid)
    for j in evidence.of("journey", role=role, outcome="confirmed"):
        rid, oid = j.get("reservation_id"), j.get("order_id")
        if rid in held and oid and held[rid].get("order_id") != oid:
            order_issues.append(f"{rid} order {oid} differs from {held[rid].get('order_id')}")
    checks.require(f"{role}: confirmed reservations match orders", not order_issues, some(order_issues))
