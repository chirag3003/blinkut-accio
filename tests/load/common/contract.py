"""The public requests that customers send, each with the check of its success."""

from common.client import Request

ORDER_STATES = {"PROCESSING", "PENDING", "PAYMENT_FAILED", "CONFIRMED", "EXPIRED", "CANCELLED", "REFUND_PENDING", "REFUNDED"}


def _missing(body, *names):
    absent = [name for name in names if not isinstance(body.get(name), str) or not body[name]]
    return f"no {' or '.join(absent)}" if absent else None


def reserve(pair, key=None, **facts):
    body = {"store_id": pair["store_id"], "product_id": pair["product_id"], "qty": pair["qty"]}
    return Request("POST", "/api/cart/reserve", body=body, key=key, may_run_out=True,
                   check=lambda b: _missing(b, "reservation_id"), facts={"role": pair["role"], **facts})


def list_store(pair, **facts):
    def check(body):
        if body.get("serviceable") is not True or not isinstance(body.get("products"), list):
            return "not a listing of a serviceable store"
        return None if product_in(body, pair) else "the product is not listed"

    return Request("GET", "/api/stores/{storeId}/products", f"/api/stores/{pair['store_id']}/products", guest=True,
                   check=check, facts={"role": pair["role"], **facts})


def product_in(listing, pair):
    return next((p for p in listing["products"] if isinstance(p, dict) and p.get("id") == pair["product_id"]), None)


def checkout(reservation, key, **facts):
    return Request("POST", "/api/checkout", body={"reservation_id": reservation}, key=key, check=_order_problem,
                   facts={"of": reservation, **facts})


def cancel(reservation, **facts):
    """Releases a reservation. The record of an accepted one says which."""
    return Request("DELETE", "/api/cart/reservations/{id}", f"/api/cart/reservations/{reservation}", success=204,
                   facts={"releases": reservation, **facts})


def poll_order(order, reservation, **facts):
    def check(body):
        if (body.get("id"), body.get("reservation_id")) != (order, reservation):
            return "another order"
        return _order_problem(body)

    return Request("GET", "/api/orders/{id}", f"/api/orders/{order}", check=check, facts=facts)


def _order_problem(body):
    return _missing(body, "id", "status") or (None if body["status"] in ORDER_STATES else f"unknown status {body['status']!r}")
