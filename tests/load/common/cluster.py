"""Joins the generator processes of one run (Flow 10 §10.2.1).

The coordinator gives each worker a share of the customers, starts them together
once all are ready and writes what each records to its shard. Messages are JSON
lines over TCP. Tokens cross this connection, so it listens on loopback unless
told otherwise; reach it from another machine through an SSH tunnel.

Never import locust here: run.py uses the coordinator.
"""

import hmac
import json
import socket
import threading
import time

FLUSH_S = 0.5
FLUSH_RECORDS = 1000  # In one message.


def share(values, index, workers):
    """The disjoint, contiguous part of a sequence that one worker has."""
    return values[len(values) * index // workers:len(values) * (index + 1) // workers]


def assignment(settings, fixture, index):
    """What one worker runs: the same scenario with its share of the customers.

    A scenario sees only its share, so it needs nothing of its own for workers.
    What belongs to one customer must therefore be in that customer's entry.
    """
    workers, users = settings["workers"], settings["users"]
    return {
        "index": index,
        "settings": settings | {"users": len(share(range(users), index, workers))},
        "fixture": fixture | {"customers": share(fixture["customers"], index, workers)},
    }


class _Peer:
    def __init__(self, connection):
        self.connection, self._sending = connection, threading.Lock()

    def send(self, message):
        try:
            with self._sending:
                self.connection.sendall(json.dumps(message).encode() + b"\n")
        except OSError:
            pass  # Its reader sees that it is gone.


def _read(incoming):
    """The next message, or None once the other side is gone."""
    try:
        line = incoming.readline()
        return json.loads(line) if line.endswith("\n") else None  # A part of a line is lost with its sender.
    except (OSError, ValueError):
        return None


class Coordinator:
    def __init__(self, directory, settings, fixture, key, address=("127.0.0.1", 0)):
        self._directory, self._settings, self._fixture, self._key = directory, settings, fixture, key
        self._expected = settings["workers"]
        self._server = socket.create_server(address)
        self.address = self._server.getsockname()[:2]
        self._lock = threading.Lock()
        self._peers, self._ready, self._gone = {}, set(), set()
        self._drained = set()
        self._started = self._aborted = False
        self._all_gone = threading.Event()
        self._threads = []
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self, wait_s=0):
        """Waits up to wait_s for the workers to have come and gone,
        then for what those that did come still have to say."""
        self._all_gone.wait(wait_s)
        self._server.close()
        deadline = time.monotonic() + 30
        for thread in list(self._threads):
            thread.join(max(deadline - time.monotonic(), 0))

    def _accept(self):
        while True:
            try:
                connection, _ = self._server.accept()
            except OSError:
                return
            thread = threading.Thread(target=self._serve, args=(connection,), daemon=True)
            self._threads.append(thread)
            thread.start()

    def _serve(self, connection):
        with connection, connection.makefile("r", encoding="utf-8") as incoming:
            hello = _read(incoming)
            if not hello or not hmac.compare_digest(str(hello.get("key")).encode(), self._key.encode()):
                return
            peer = _Peer(connection)
            with self._lock:
                index = len(self._peers)
                if index >= self._expected:
                    return
                self._peers[index] = peer
            peer.send({"now": time.time()})  # On its own, so that the worker can compare clocks.
            peer.send(assignment(self._settings, self._fixture, index))
            try:
                with open(self._directory / f"shard-{index}.jsonl", "x", encoding="utf-8") as shard:
                    while message := _read(incoming):
                        self._handle(index, message, shard)
            finally:
                self._leave(index)

    def _handle(self, index, message, shard):
        if "records" in message:
            shard.writelines(message["records"])
            shard.flush()
        elif "ready" in message:
            with self._lock:
                self._ready.add(index)
                if len(self._ready) == self._expected and not self._aborted:
                    self._started = True
                    self._broadcast({"start": True})
                elif self._aborted:
                    self._peers[index].send({"start": False})
        elif "drained" in message:
            with self._lock:
                self._drained.add(index)
                self._proceed()

    def _leave(self, index):
        with self._lock:
            self._gone.add(index)
            if not self._started:  # A worker is missing, so nobody starts.
                self._aborted = True
                self._broadcast({"start": False})
            self._proceed()
            # After an aborted start, whoever comes later is told so at once.
            if len(self._gone) == len(self._peers) and (self._aborted or len(self._peers) == self._expected):
                self._all_gone.set()

    def _proceed(self):
        """Lets the first worker do what must follow everybody's work."""
        if len(self._drained | self._gone) == self._expected and 0 in self._drained - self._gone:
            self._peers[0].send({"proceed": True})

    def _broadcast(self, message):
        for index, peer in self._peers.items():
            if index not in self._gone:
                peer.send(message)


class Link:
    """A worker's end. It is also the stream that its recorder writes to."""

    def __init__(self, address, key, wait_s):
        """Waits up to wait_s for the coordinator, which may not be up yet."""
        deadline = time.monotonic() + wait_s
        while True:
            try:
                self._socket = socket.create_connection(address, timeout=10)
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)
        self._socket.settimeout(None)
        self._incoming = self._socket.makefile("r", encoding="utf-8")
        self._sending = threading.Lock()
        sent = time.time()
        self._send({"key": key})
        greeting = _read(self._incoming)
        received = time.time()
        assigned = _read(self._incoming)
        if not greeting or not assigned:
            raise ConnectionError("the coordinator refused this worker: wrong key, or all workers have joined")
        self.clock_offset_s = (sent + received) / 2 - greeting["now"]
        self.index, self.settings, self.fixture = assigned["index"], assigned["settings"], assigned["fixture"]
        self._decided, self._proceeding, self._closing = threading.Event(), threading.Event(), threading.Event()
        self._go = False
        self._buffer = []
        self._reader = threading.Thread(target=self._listen, daemon=True)
        self._flusher = threading.Thread(target=self._flush_often, daemon=True)
        self._reader.start()
        self._flusher.start()

    def await_start(self, ready, timeout):
        """Reports this worker ready. True once every worker is."""
        self._send({"ready": ready})
        self._decided.wait(timeout)
        return self._go

    def drained(self, timeout):
        """Reports the measured work done. True for the one worker that goes on
        to what must follow, once the others have drained too."""
        self._send({"drained": True})
        if self.index != 0:
            return False
        if not self._proceeding.wait(timeout):
            raise TimeoutError("the other workers did not drain")
        return True

    def write(self, line):
        self._buffer.append(line)

    def close(self):
        """Delivers what is buffered and waits for the coordinator to have it."""
        self._closing.set()
        self._flusher.join()
        self._flush()
        self._socket.shutdown(socket.SHUT_WR)
        self._reader.join(30)
        self._socket.close()

    def _listen(self):
        while message := _read(self._incoming):
            if "start" in message:
                self._go = message["start"]
                self._decided.set()
            elif "proceed" in message:
                self._proceeding.set()
        self._decided.set()  # A lost coordinator starts nothing.

    def _flush_often(self):
        while not self._closing.wait(FLUSH_S):
            self._flush()

    def _flush(self):
        with self._sending:
            while self._buffer:
                batch = self._buffer[:FLUSH_RECORDS]
                try:
                    self._socket.sendall(json.dumps({"records": batch}).encode() + b"\n")
                except OSError:
                    return  # The shard stays cut off, which the report sees.
                del self._buffer[:len(batch)]

    def _send(self, message):
        with self._sending:
            try:
                self._socket.sendall(json.dumps(message).encode() + b"\n")
            except OSError:
                pass
