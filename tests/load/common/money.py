"""Joins the audited orders, payments and refunds to the reservations and to what
customers were told, by ID (Flow 10 §10.6)."""

from collections import Counter

from common.stock import some, unanswered

LISTS = ("orders", "attempts", "payments", "refunds", "inbox", "events")
OPEN = ("PROCESSING", "PENDING", "REFUND_PENDING")  # An order without an outcome.
ONCE = ("OrderCreated", "OrderConfirmed", "OrderExpired", "OrderCancelled")


def check_money(checks, evidence, roles):
    """Only a complete checkout section can pass."""
    money = evidence.closing.get("checkout")
    complete = isinstance(money, dict) and all(isinstance(money.get(name), list) for name in LISTS)
    pairs = [evidence.audited("closing", evidence.pairs[role]) for role in roles]
    if not checks.confirm("payment evidence in the closing audit", complete and all(pairs),
                          "" if complete and all(pairs) else "no complete checkout and inventory sections"):
        return
    reservations = {r["id"]: r | {"store_id": p["store_id"], "product_id": p["product_id"]}
                    for p in pairs for r in p["reservations"]}
    orders = {o["id"]: o for o in money["orders"]}
    checks.confirm("purchases were made", bool(orders) and bool(money["payments"]),
                   f"{len(orders)} orders, {len(money['payments'])} payments")
    _duplicates(checks, money)
    _matched(checks, money, orders, reservations)
    _told(checks, evidence, orders)
    _accounted(checks, money, orders, reservations)
    _outcomes(checks, money, orders)


def _duplicates(checks, money):
    per_reservation = Counter(o["reservation_id"] for o in money["orders"])
    _none(checks, "one order for each reservation", [r for r, n in per_reservation.items() if n > 1])
    refunded = {r["payment_id"] for r in money["refunds"]}
    per_attempt = Counter(p["payment_attempt_id"] for p in money["payments"])
    kept = Counter(p["order_id"] for p in money["payments"] if p["status"] == "SUCCEEDED" and p["payment_id"] not in refunded)
    _none(checks, "no duplicate capture",
          [f"attempt {a} has {n} payments" for a, n in per_attempt.items() if n > 1]
          + [f"order {o} was charged {n} times" for o, n in kept.items() if n > 1])
    per_payment = Counter(r["payment_id"] for r in money["refunds"])
    _none(checks, "no duplicate refund", [f"payment {p} has {n} refunds" for p, n in per_payment.items() if n > 1])
    announced = Counter((e["order_id"], e["event_type"]) for e in money["events"] if e["event_type"] in ONCE)
    applied = Counter(i["payment_id"] for i in money["inbox"]
                      if i["event_type"] == "payment.succeeded" and i["status"] == "PROCESSED")
    _none(checks, "no duplicate business effect",
          [f"order {o} has {n} {event}" for (o, event), n in announced.items() if n > 1]
          + [f"payment {p} was applied {n} times" for p, n in applied.items() if n > 1])


def _matched(checks, money, orders, reservations):
    strangers = []
    for order in orders.values():
        held = reservations.get(order["reservation_id"])
        if held is None or held["user_id"] != order["user_id"] or any(
                order[field] not in (None, held[field]) for field in ("store_id", "product_id", "qty")):
            strangers.append(order["id"])
    _none(checks, "every order is of an audited reservation", strangers)
    attempts = {a["id"]: a for a in money["attempts"]}
    payments = {p["payment_id"]: p for p in money["payments"]}
    loose = [f"attempt {a['id']}" for a in money["attempts"] if a["order_id"] not in orders]
    loose += [f"payment {p['payment_id']}" for p in money["payments"]
              if attempts.get(p["payment_attempt_id"], {}).get("order_id") != p["order_id"]]
    loose += [f"refund {r['refund_id']}" for r in money["refunds"] if r["payment_id"] not in payments]
    loose += [f"callback {i['event_id']}" for i in money["inbox"]
              if payments.get(i["payment_id"], {}).get("payment_attempt_id") != i["payment_attempt_id"]]
    loose += [f"event of order {e['order_id']}" for e in money["events"] if e["order_id"] not in orders]
    _none(checks, "every payment record belongs to an order", loose)


def _told(checks, evidence, orders):
    """What customers were told, against what the database holds."""
    told = {}  # Order ID -> (customer, reservation).
    for attempt in evidence.of("attempt", ruling="accept"):
        if attempt.get("order_id"):
            told[attempt["order_id"]] = (attempt["customer"], attempt.get("of"))
    wrong = [order for order, (customer, reservation) in told.items()
             if order not in orders
             or (orders[order]["user_id"], orders[order]["reservation_id"]) != (customer, reservation)]
    confirmed = [j["order_id"] for j in evidence.of("journey", outcome="confirmed")]
    wrong += [o for o in confirmed if orders.get(o, {}).get("status") != "CONFIRMED" and o not in wrong]
    _none(checks, "orders are as customers were told", wrong)
    could_not = unanswered(evidence)
    untold = [o for o in orders.values() if o["id"] not in told]
    _none(checks, "every order was told to its customer", [o["id"] for o in untold if not could_not(o["user_id"])])
    checks.confirm("every checkout was answered", not [o for o in untold if could_not(o["user_id"])],
                   f"{len(untold)} orders were not told" if untold else "")


def _accounted(checks, money, orders, reservations):
    """Every capture pays for a sale or was returned in full, and never both."""
    refunds = {r["payment_id"]: r for r in money["refunds"]}
    captures = [p for p in money["payments"] if p["status"] == "SUCCEEDED"]
    wrong, open_ends, fulfilled = [], [], Counter()
    for payment in captures:
        order = orders.get(payment["order_id"], {})
        refund = refunds.get(payment["payment_id"])
        returned = bool(refund) and refund["status"] == "SUCCEEDED" and refund["amount"] == payment["amount"]
        sold = (order.get("status") == "CONFIRMED" and order["fulfilling_attempt_id"] == payment["payment_attempt_id"]
                and reservations.get(order["reservation_id"], {}).get("status") == "CONFIRMED")
        if sold:
            fulfilled[order["id"]] += 1
        if sold and payment["amount"] == order["amount"] and not refund:
            continue
        if returned and not sold:
            continue
        unfinished = order.get("status") in OPEN or (refund or {}).get("status") == "PENDING"
        (open_ends if unfinished else wrong).append(payment["payment_id"])
    checks.require("every capture is accounted for", not wrong, some(wrong))
    checks.confirm("every capture is accounted for by now", not open_ends, some(open_ends))
    confirmed = [o for o in orders.values() if o["status"] == "CONFIRMED"]
    _none(checks, "every confirmed order has its sale and one capture",
          [o["id"] for o in confirmed if fulfilled[o["id"]] != 1])
    sold_to = {o["reservation_id"] for o in confirmed}
    finishing = {o["reservation_id"] for o in orders.values() if o["status"] in OPEN}
    _none(checks, "every sold reservation has a confirmed order",
          [r["id"] for r in reservations.values()
           if r["status"] == "CONFIRMED" and r["id"] not in sold_to | finishing])


def _outcomes(checks, money, orders):
    without = [o["id"] for o in orders.values() if o["status"] in OPEN]
    checks.confirm("every order reached an outcome", not without, some(without))
    quarantined = [i["event_id"] for i in money["inbox"] if i["status"] == "DEAD_LETTER"]
    _none(checks, "no callback was applied to the wrong thing or dead-lettered", quarantined)
    waiting = [i["event_id"] for i in money["inbox"] if i["status"] == "RECEIVED"]
    checks.confirm("every callback was applied", not waiting, some(waiting))


def _none(checks, name, found):
    checks.require(name, not found, some(found))
