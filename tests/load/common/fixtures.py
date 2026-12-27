"""Prepares a run through the public API, outside every measurement (Flow 10 §10.3)."""

import json
import time
import urllib.error
import urllib.request
from urllib.parse import quote

SETUP_TIMEOUT_S = 180  # The Gateway signs one token for each customer.
LISTED_WITHIN_S = 30


class SetupError(RuntimeError):
    """The run cannot start. Nothing was measured."""


class Api:
    def __init__(self, host, timeout=10):
        self._host, self._timeout = host, timeout
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)

    def call(self, method, path, body=None, timeout=None):
        """Returns (status, body), where the body is decoded if it is JSON."""
        request = urllib.request.Request(
            self._host + path, method=method, data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with self._opener.open(request, timeout=timeout or self._timeout) as response:
                status, raw = response.status, response.read()
        except urllib.error.HTTPError as refusal:
            status, raw = refusal.code, refusal.read()
        except OSError as error:
            raise SetupError(f"{method} {path}: {getattr(error, 'reason', error)}") from None
        try:
            return status, json.loads(raw)
        except ValueError:
            return status, raw.decode(errors="replace")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def check_health(api):
    for path in ("/healthz", "/healthz/catalog"):
        status, body = api.call("GET", path)
        if status != 200:
            raise SetupError(f"GET {path} answered {status}, not 200")


def seed_pair(api, store, product, stock, users):
    """Sets up a fresh pair once. Returns its customers as {"id", "token"}."""
    status, body = api.call("POST", "/api/eval/setup", {"store_id": store, "product_id": product, "stock": stock, "users": users},
                            timeout=SETUP_TIMEOUT_S)
    if status == 404:
        raise SetupError("evaluation setup is not available: start the Gateway with EVAL_ENABLED=true")
    if status != 200:
        raise SetupError(f"evaluation setup answered {status}")
    try:
        customers = [{"id": u["id"], "token": u["token"]} for u in body["users"]]
    except (TypeError, KeyError):
        raise SetupError("evaluation setup answered without users") from None
    if len(customers) != users or any(len({c[field] for c in customers}) != users for field in ("id", "token")):
        raise SetupError(f"evaluation setup did not return {users} distinct customers")
    return customers


def require_flash_product(api, product):
    """Setup would create a missing product as an ordinary one, so look first."""
    status, body = api.call("GET", "/api/products/" + quote(product, safe=""))
    if status != 200 or body.get("is_flash_sale") is not True:
        raise SetupError(f"{product} is not an active flash product here: seed the sale first, or name another FLASH_PRODUCT")


def await_listing(api, store, product, is_flash_sale):
    """Waits until customers can see the product with its stock, and checks its flag."""
    deadline = time.monotonic() + LISTED_WITHIN_S
    while True:
        status, body = api.call("GET", f"/api/stores/{quote(store, safe='')}/products")
        found = [p for p in body["products"] if p["id"] == product] if status == 200 else []
        if found and found[0]["availability"] in ("IN_STOCK", "LOW_STOCK"):
            if found[0]["is_flash_sale"] is not is_flash_sale:
                raise SetupError(f"{product} has is_flash_sale={found[0]['is_flash_sale']}, not {is_flash_sale}")
            return
        if time.monotonic() > deadline:
            raise SetupError(f"{product} was not listed in stock at {store} within {LISTED_WITHIN_S} s")
        time.sleep(0.5)


def pair(role, store, product, stock, is_flash_sale):
    """What a pair looks like in fixture.json. Every reservation takes one unit."""
    return {"role": role, "store_id": store, "product_id": product, "stock": stock, "qty": 1, "is_flash_sale": is_flash_sale}


def without_tokens(fixture):
    return {"customers": [c["id"] for c in fixture["customers"]], "pairs": fixture["pairs"]}
