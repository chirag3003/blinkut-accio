"""Draws what the generator used over time, as one SVG without any library."""

from xml.sax.saxutils import escape

WIDTH, HEIGHT, LEFT, TOP = 720, 120, 60, 24
COLOURS = ("#0072b2", "#d55e00", "#009e73", "#cc79a7", "#e69f00", "#56b4e9")
PANELS = (
    ("CPU, % of one core", lambda s: s["cpu_percent"]),
    ("Host CPU, %", lambda s: s["host_cpu_percent"]),
    ("Memory of the process, MiB", lambda s: s["rss_mb"]),
    ("Network sent and received, KiB/s", lambda s: (s["sent_bytes_s"] + s["received_bytes_s"]) / 1024),
    ("Customers", lambda s: s["users"]),
)


def resources(samples):
    """One panel for each figure and one line for each worker, or None without samples."""
    if not samples:
        return None
    first = min(s["at"] for s in samples)
    length = max(max(s["at"] for s in samples) - first, 1)
    workers = sorted({s["worker"] for s in samples})
    total = len(PANELS) * (HEIGHT + TOP) + TOP
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {total}" font-family="sans-serif" font-size="11">',
           f'<rect width="{WIDTH}" height="{total}" fill="white"/>']
    for n, (title, value) in enumerate(PANELS):
        top = n * (HEIGHT + TOP) + TOP
        highest = max(max(value(s) for s in samples), 1)
        out.append(f'<text x="{LEFT}" y="{top - 6}">{escape(title)} (peak {highest:.0f})</text>')
        out.append(f'<rect x="{LEFT}" y="{top}" width="{WIDTH - LEFT - 8}" height="{HEIGHT}" fill="none" stroke="#999"/>')
        for worker in workers:
            points = " ".join(
                f"{LEFT + (s['at'] - first) / length * (WIDTH - LEFT - 8):.1f},{top + HEIGHT - value(s) / highest * HEIGHT:.1f}"
                for s in samples if s["worker"] == worker)
            out.append(f'<polyline points="{points}" fill="none" stroke="{COLOURS[worker % len(COLOURS)]}"/>')
    out.append(f'<text x="{LEFT}" y="{total - 6}">{length:.0f} s; one line for each of {len(workers)} workers</text></svg>')
    return "\n".join(out) + "\n"
