"""Compares what customers were told with the audited stock of one pair (Flow 10 §10.4)."""

from collections import Counter
from datetime import datetime


def audit_pair(checks, evidence, role, *, state, moves):
    """For a pair whose reservations all end in one state and are never undone.

    state is that state, and moves the stock movements each reservation makes to
    reach it. Returns the figures for the report; None marks a missing result.
    """
    pair = evidence.pairs.get(role)
    if not checks.confirm(f"{role}: fixture recorded", pair is not None):
        return {}
    told = evidence.acknowledged(role)
    opening = evidence.audited("opening", pair)
    closing = evidence.audited("closing", pair)
    facts = excess(checks, role, pair, told, closing)

    if checks.confirm(f"{role}: opening stock read", opening is not None, "no opening audit" if opening is None else ""):
        checks.require(f"{role}: opened untouched", _untouched(opening, pair["stock"]), f"stock row {opening['stock']}")
    if not checks.confirm(f"{role}: closing audit", closing is not None, "no closing audit" if closing is None else ""):
        return facts
    if not checks.require(f"{role}: stock row exists", closing["stock"] is not None,
                          "" if closing["stock"] else "does the audit read the database behind HOST?"):
        return facts
    _invariants(checks, role, pair, closing)
    if not _in_time(checks, role, closing):
        return facts
    others = [r for r in closing["reservations"] if r["status"] != state]
    changes = [f"{r['id']} is {r['status']}" for r in others[:3]]
    if opening and opening["stock"]:
        made = closing["stock"]["version"] - opening["stock"]["version"]
        due = moves * len(closing["reservations"])
        if made != due:
            changes.append(f"{made} stock movements, not {due}")
    checks.require(f"{role}: no unexpected mutation", not changes, "; ".join(changes))
    _match(checks, evidence, role, pair, told, closing["reservations"])
    return facts


def excess(checks, role, pair, told, closing):
    """Two observations of the same units: the larger counts, never the sum."""
    stock = pair["stock"]
    acknowledged = len(told) * pair["qty"]
    facts = {
        "opening_units": stock, "acknowledged_units": acknowledged, "client_excess": max(0, acknowledged - stock),
        "live_units": None, "confirmed_units": None, "database_excess": None, "oversell_units": None,
    }
    checks.require(f"{role}: no excess told to customers", facts["client_excess"] == 0,
                   f"{acknowledged} units acknowledged of {stock}")
    if closing is not None and closing["stock"] is not None:
        held = closing["live_units"] + closing["confirmed_units"]
        facts |= {"live_units": closing["live_units"], "confirmed_units": closing["confirmed_units"],
                  "database_excess": max(0, held - stock)}
        facts["oversell_units"] = max(facts["client_excess"], facts["database_excess"])
        checks.require(f"{role}: no excess in the database", facts["database_excess"] == 0, f"{held} units held of {stock}")
    return facts


def _untouched(found, stock):
    row = found["stock"]
    return bool(row) and not found["reservations"] and (
        row["total_stocked"], row["available"], row["reserved"], row["sold"]) == (stock, stock, 0, 0)


def _invariants(checks, role, pair, closing):
    row = closing["stock"]
    listed = Counter()
    for r in closing["reservations"]:
        listed[r["status"]] += r["qty"]
    counters = (row["available"], row["reserved"], row["sold"])
    wrong = [what for what, holds in {
        "a counter is negative": min(counters) >= 0,
        "the counters do not add up": sum(counters) == row["total_stocked"],
        "the total is not the opening stock": row["total_stocked"] == pair["stock"],
        "live units differ from reserved": closing["live_units"] == row["reserved"],
        "confirmed units differ from sold": closing["confirmed_units"] == row["sold"],
        "the listed reservations differ from the sums":
            (listed["ACTIVE"] + listed["PAYMENT_PENDING"], listed["CONFIRMED"])
            == (closing["live_units"], closing["confirmed_units"]),
    }.items() if not holds]
    checks.require(f"{role}: stock invariants hold", not wrong, "; ".join(wrong + [f"stock row {row}"] if wrong else []))


def _in_time(checks, role, closing):
    """Expiry returns units, after which the snapshot says little about the run."""
    open_ended = [r for r in closing["reservations"] if r["status"] in ("ACTIVE", "EXPIRED")]
    first = min((datetime.fromisoformat(r["expires_at"]) for r in open_ended), default=None)
    in_time = first is None or closing["taken_at"] < first
    return checks.confirm(f"{role}: audited before the first expiry", in_time,
                          "" if in_time else f"audited at {closing['taken_at']}, first expiry at {first}")


def _match(checks, evidence, role, pair, told, reservations):
    held = {r["id"]: r for r in reservations}
    undecided = evidence.customers - {
        j["customer"] for j in evidence.of("journey", role=role) if j["outcome"] not in ("unknown", "refused", "queue_abandoned")}
    wrong, open_ends = [], []
    for reservation, customers in told.items():
        if reservation not in held:
            wrong.append(f"{reservation} was acknowledged but is not in the database")
        elif customers != {held[reservation]["user_id"]} or held[reservation]["qty"] != pair["qty"]:
            wrong.append(f"{reservation} belongs to another customer or has another quantity")
    for reservation, row in held.items():
        if reservation in told:
            continue
        if row["user_id"] in undecided:
            open_ends.append(reservation)
        else:
            wrong.append(f"{reservation} is in the database but its customer was not told")
    owners = Counter(row["user_id"] for row in reservations)
    owners.update(customer for r, customers in told.items() if r not in held for customer in customers)
    wrong += [f"customer {customer} has {n} reservations" for customer, n in owners.items() if n > 1]
    checks.require(f"{role}: reservations match by ID", not wrong, "; ".join(wrong[:3]) + (f" ({len(wrong)} in all)" if wrong else ""))
    checks.confirm(f"{role}: every reservation was reported to its customer", not open_ends,
                   f"{len(open_ends)} held by customers without an answer" if open_ends else "")


# Stock movements that a reservation has made to reach its state.
MOVES = {"ACTIVE": 1, "PAYMENT_PENDING": 1, "CONFIRMED": 2, "RELEASED": 2, "EXPIRED": 2}


def audit_flow(checks, evidence, role):
    """For a pair whose reservations are sold, released and expired during the run.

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
    row = closing["stock"] if closing else None
    held = {r["id"]: r for r in closing["reservations"]} if closing else {}
    # What customers may still believe to be theirs.
    promised = sum(pair["qty"] for r in told if r not in released and held.get(r, {}).get("status") != "EXPIRED")
    facts = {
        "opening_units": pair["stock"], "acknowledged_units": promised, "client_excess": max(0, promised - pair["stock"]),
        "live_units": None, "confirmed_units": None, "database_excess": None, "oversell_units": None,
    }
    checks.require(f"{role}: no excess told to customers", facts["client_excess"] == 0,
                   f"{promised} units promised of {pair['stock']}")
    if checks.confirm(f"{role}: opening stock read", opening is not None):
        checks.require(f"{role}: opened untouched", _untouched(opening, pair["stock"]), f"stock row {opening['stock']}")
    if not checks.confirm(f"{role}: closing audit", closing is not None, "" if closing else "no closing audit"):
        return facts
    if not checks.require(f"{role}: stock row exists", row is not None,
                          "" if row else "does the audit read the database behind HOST?"):
        return facts
    units = closing["live_units"] + closing["confirmed_units"]
    facts |= {"live_units": closing["live_units"], "confirmed_units": closing["confirmed_units"],
              "database_excess": max(0, units - pair["stock"])}
    facts["oversell_units"] = max(facts["client_excess"], facts["database_excess"])
    checks.require(f"{role}: no excess in the database", facts["database_excess"] == 0, f"{units} units held of {pair['stock']}")
    _invariants(checks, role, pair, closing)
    if opening and opening["stock"]:
        made = row["version"] - opening["stock"]["version"]
        due = sum(MOVES[r["status"]] for r in held.values())
        checks.require(f"{role}: no unexpected mutation", made == due,
                       "" if made == due else f"{made} stock movements, not {due}")
    kept = sorted(r for r in released if held.get(r, {}).get("status") not in ("RELEASED", "EXPIRED"))
    checks.require(f"{role}: released reservations stayed released", not kept, some(kept))
    wrong = [r for r, customers in told.items() if r not in held or customers != {held[r]["user_id"]}
             or held[r]["qty"] != pair["qty"]]
    checks.require(f"{role}: reservations match by ID", not wrong, some(wrong))
    untold = sorted(set(held) - set(told))
    could_not = unanswered(evidence)
    lost = [r for r in untold if could_not(held[r]["user_id"])]
    checks.require(f"{role}: every reservation was told to its customer", len(lost) == len(untold),
                   some([r for r in untold if r not in lost]))
    checks.confirm(f"{role}: every reservation was answered", not lost, some(lost))
    return facts


def unanswered(evidence):
    """Whether a customer may have done something without learning of it: a
    request got no definite answer, or a journey was cut off before it."""
    silent = {a["customer"] for a in evidence.of("attempt", ruling="replay")}
    cut_off = any(f["value"] for f in evidence.of("fact", name="unfinished_journeys"))
    return lambda customer: cut_off or customer in silent


def some(found):
    return f"{found[0]} and {len(found) - 1} more" if len(found) > 1 else "".join(found)
