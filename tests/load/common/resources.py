"""What a generator process and its machine use, and when that limits a measurement
(Flow 10 §10.2 and §10.9)."""

import time

import psutil

LAG_LIMIT_MS = 500  # A second's sleep that takes this much longer means requests leave late too.
SHORTEST_S = 0.05  # A CPU share or a rate over less is noise: the clock of CPU time ticks every 10 ms.


class Sampler:
    def __init__(self):
        self._process = psutil.Process()
        self._process.cpu_percent()  # The first call only sets its start.
        self._at, self._net, self._cpu = time.monotonic(), _network(), _cpu()

    def sample(self):
        """Use since the previous sample. CPU of the process is in % of one core."""
        now, net = time.monotonic(), _network()
        seconds = max(now - self._at, 1e-9)
        sent, received = ((new - old) / seconds for new, old in zip(net, self._net))
        cpu = _cpu()
        busy, total = (new - old for new, old in zip(cpu, self._cpu))
        self._at, self._net, self._cpu = now, net, cpu
        return {
            "at": time.time(), "interval_s": seconds,
            "cpu_percent": self._process.cpu_percent(), "host_cpu_percent": 100 * busy / total if total > 0 else 0.0,
            "rss_mb": self._process.memory_info().rss / 2**20, "host_memory_percent": psutil.virtual_memory().percent,
            "sent_bytes_s": sent, "received_bytes_s": received,
        }


def machine():
    return {"cpus": psutil.cpu_count(), "memory_mb": round(psutil.virtual_memory().total / 2**20)}


def _cpu():
    """Seconds this machine's CPUs have been busy, and in all. psutil.cpu_percent
    keeps its start for each thread, and under gevent each greenlet is one."""
    times = psutil.cpu_times()
    total = sum(times) - getattr(times, "guest", 0) - getattr(times, "guest_nice", 0)  # Counted in user time too.
    return total - times.idle - getattr(times, "iowait", 0), total


def _network():
    """Bytes sent and received by this machine, without loopback."""
    counters = [c for name, c in psutil.net_io_counters(pernic=True).items() if not name.startswith("lo")]
    return sum(c.bytes_sent for c in counters), sum(c.bytes_recv for c in counters)


def peaks(samples):
    """The highest of each figure, or None where nothing was sampled."""
    names = ("cpu_percent", "host_cpu_percent", "rss_mb", "host_memory_percent", "sent_bytes_s", "received_bytes_s", "lag_ms", "users")
    levels = ("rss_mb", "host_memory_percent", "lag_ms", "users")  # Good after any interval.
    return {name: max((s[name] for s in samples
                       if s.get(name) is not None and (name in levels or s["interval_s"] >= SHORTEST_S)), default=None)
            for name in names}


def saturation(samples, workers, limit_percent, network_mbit=None):
    """Why the generator, not the system under test, may have bounded the figures.

    Only samples of the measured interval count, and every worker needs one.
    """
    limitations = []
    for worker in range(workers):
        measured = [s for s in samples if s["worker"] == worker and s["phase"] == "measured" and s["interval_s"] >= SHORTEST_S]
        if not measured:
            limitations.append(f"generator worker {worker} has no resource sample of the measured interval: saturation is unknown")
            continue
        found = [
            (what, sum(value(s) >= limit for s in measured))
            for what, value, limit in (
                (f"{limit_percent}% of one CPU core", lambda s: s["cpu_percent"], limit_percent),
                (f"{limit_percent}% of its machine's CPU", lambda s: s["host_cpu_percent"], limit_percent),
                (f"{limit_percent}% of its machine's memory", lambda s: s["host_memory_percent"], limit_percent),
                (f"an event loop {LAG_LIMIT_MS} ms late", lambda s: s.get("lag_ms") or 0, LAG_LIMIT_MS),
                *(((f"{limit_percent}% of its {network_mbit} Mbit/s link",
                    lambda s: max(s["sent_bytes_s"], s["received_bytes_s"]) * 8 / 1e6,
                    network_mbit * limit_percent / 100),) if network_mbit else ()),
            )
        ]
        limitations += [f"generator worker {worker} reached {what} in {n} of {len(measured)} samples" for what, n in found if n]
    return limitations
