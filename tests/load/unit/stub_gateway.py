"""A Gateway in memory for tests of the whole load command, with faults to plant.

Started as a program it is the audit command: it prints what the stub at the
address in its first argument holds.
"""

import json
import sys
import threading
import urllib.request
import uuid
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Gateway:
    def __init__(self, oversell=0, lose=0, always_lose=0, on_first_reserve=None):
        """lose: how many customers get no answer to their first request, though it
        was done. always_lose: how many never get one. on_first_reserve: called
        once, before anybody's reservation is answered."""
        self.oversell, self.lose, self.always_lose = oversell, lose, always_lose
        self.stocks, self.held, self.owners, self.unlucky = {}, {}, {}, {}
        self.sold, self.orders = {}, {}  # Pair -> [(reservation, owner)], order -> its purchase.
        self.lock = threading.Lock()
        self.on_first_reserve = on_first_reserve
        stub = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                self.reply(*stub.get(self.path))

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                token = self.headers.get("Authorization", "").removeprefix("Bearer ")
                routes = {"/api/eval/setup": lambda: stub.setup(body), "/api/checkout": lambda: stub.checkout(body)}
                answer = routes.get(self.path, lambda: stub.reserve(body, token))()
                if answer is None:
                    self.close_connection = True
                else:
                    self.reply(*answer)

            def reply(self, status, body):
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("X-Correlation-ID", self.headers.get("X-Correlation-ID", ""))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args):
                pass

        class Server(ThreadingHTTPServer):
            request_queue_size = 128
            daemon_threads = True

            def handle_error(self, request, client_address):
                pass  # A test killed the worker that was asking.

        self.server = Server(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def setup(self, body):
        users = [{"id": str(uuid.uuid4()), "token": f"eyJstub-{uuid.uuid4()}"} for _ in range(body["users"])]
        self.owners |= {u["token"]: u["id"] for u in users}
        self.stocks[body["store_id"], body["product_id"]] = body["stock"]
        if len(users) > 1:
            tokens = [u["token"] for u in users]
            self.unlucky = dict.fromkeys(tokens[:self.lose], 1) | dict.fromkeys(tokens[self.lose:][:self.always_lose], 99)
        return 200, {"users": users}

    def reserve(self, body, token):
        pair, owner = (body["store_id"], body["product_id"]), self.owners[token]
        with self.lock:
            if self.on_first_reserve:
                hook, self.on_first_reserve = self.on_first_reserve, None
                hook()
            held = self.held.setdefault(pair, {})
            if owner not in held and len(held) + len(self.sold.get(pair, [])) < self.stocks[pair] + (self.oversell if self.stocks[pair] > 2 else 0):
                held[owner] = str(uuid.uuid4())
            if self.unlucky.get(token, 0) > 0:
                self.unlucky[token] -= 1
                return None
            return (200, {"reservation_id": held[owner]}) if owner in held else (409, {"code": "INSUFFICIENT_STOCK"})

    def checkout(self, body):
        """Payment succeeds at once: the unit is sold and the order confirmed."""
        with self.lock:
            pair, owner = next((p, o) for p, held in self.held.items() for o, r in held.items() if r == body["reservation_id"])
            reservation = self.held[pair].pop(owner)
            order = str(uuid.uuid4())
            self.sold.setdefault(pair, []).append((reservation, owner, order))
            self.orders[order] = {"id": order, "reservation_id": reservation, "user_id": owner, "pair": pair}
        return 200, {"id": order, "status": "PENDING"}

    def get(self, path):
        if path.startswith("/api/orders/"):
            order = self.orders[path.split("/")[3]]
            return 200, {"id": order["id"], "reservation_id": order["reservation_id"], "status": "CONFIRMED"}
        if path == "/audit":
            return 200, self.audit()
        if path.startswith("/api/stores/"):
            store = path.split("/")[3]
            return 200, {"serviceable": True, "products": [
                {"id": p, "is_flash_sale": False, "availability": "IN_STOCK"} for s, p in self.stocks if s == store]}
        return 200, "ok"

    def audit(self):
        now, pairs = datetime.now(UTC), []
        expires = (now + timedelta(minutes=5)).isoformat()
        for (store, product), stock in self.stocks.items():
            held = self.held.get((store, product), {})
            sold = self.sold.get((store, product), [])
            listed = [(r, owner, "ACTIVE", None) for owner, r in held.items()] + [(r, owner, "CONFIRMED", oid) for r, owner, oid in sold]
            pairs.append({
                "store_id": store, "product_id": product, "live_units": len(held), "confirmed_units": len(sold),
                "stock": {"total_stocked": stock, "available": stock - len(listed), "reserved": len(held), "sold": len(sold),
                          "version": 1 + len(held) + 2 * len(sold)},
                "reservations": [{"id": r, "user_id": owner, "qty": 1, "status": status, "expires_at": expires, "order_id": oid}
                                 for r, owner, status, oid in listed]})
        return {"inventory": {"taken_at": now.isoformat(), "pairs": pairs}, "checkout": self.money(now.isoformat())}

    def money(self, now):
        found = {name: [] for name in ("orders", "attempts", "payments", "refunds", "inbox", "events")}
        for order, bought in self.orders.items():
            attempt, payment = f"a-{order}", f"p-{order}"
            found["orders"].append({
                "id": order, "user_id": bought["user_id"], "reservation_id": bought["reservation_id"], "status": "CONFIRMED",
                "current_attempt_id": attempt, "fulfilling_attempt_id": attempt, "store_id": bought["pair"][0],
                "product_id": bought["pair"][1], "qty": 1, "amount": 100, "created_at": now, "confirmed_at": now})
            found["attempts"].append({"id": attempt, "order_id": order, "payment_id": payment, "payment_status": "SUCCEEDED",
                                      "payment_deadline": now, "created_at": now})
            found["payments"].append({"payment_id": payment, "payment_attempt_id": attempt, "order_id": order, "amount": 100,
                                      "scenario": "success", "status": "SUCCEEDED", "created_at": now, "resolves_at": now})
            found["events"].append({"order_id": order, "event_type": "OrderConfirmed"})
        return found


if __name__ == "__main__":
    print(urllib.request.urlopen(sys.argv[1] + "/audit").read().decode())
