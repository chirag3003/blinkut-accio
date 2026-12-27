"""Reads what one run left in its directory. The verdict rests on this alone.

settings.json     resolved settings
fixture.json      customers and pairs, without tokens
shard-<node>.jsonl  what a generator process observed, closed by an end record
audit-opening.json, audit-closing.json  output of the audit command
generator.json    how the generator ended
"""

import json
from datetime import datetime
from pathlib import Path


class Evidence:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.settings = self._json("settings.json") or {}
        fixture = self._json("fixture.json") or {}
        self.customers = set(fixture.get("customers", []))
        self.pairs = {pair["role"]: pair for pair in fixture.get("pairs", [])}
        self.generator = self._json("generator.json") or {}
        self.opening = self._json("audit-opening.json") or {}
        self.closing = self._json("audit-closing.json") or {}
        self.gaps = []  # Why the generator's records are not complete.
        self.records = self._shards()

    def of(self, kind, **facts):
        return [r for r in self.records if r["kind"] == kind and all(r.get(k) == v for k, v in facts.items())]

    def measured(self):
        return self.of("attempt", phase="measured")

    @property
    def window(self):
        """(opened at, seconds) of the measured interval, or None.

        Each process measures its own length on a monotonic clock. The wall
        clock only places the processes' intervals next to each other.
        """
        windows = self.of("window")
        if not windows or not all(w.get("seconds", 0) > 0 and "opened_at" in w for w in windows):
            return None
        opened = min(w["opened_at"] for w in windows)
        return opened, max(w["opened_at"] - opened + w["seconds"] for w in windows)

    def acknowledged(self, role):
        """Reservation ID -> customers who were told it is theirs. Retries repeat an ID."""
        told = {}
        for attempt in self.of("attempt", role=role):
            if attempt["reservation_id"]:
                told.setdefault(attempt["reservation_id"], set()).add(attempt["customer"])
        return told

    def audited(self, when, pair):
        """The pair in the opening or closing snapshot, with the time it was taken, or None."""
        section = getattr(self, when).get("inventory") or {}
        for found in section.get("pairs") or []:
            if (found["store_id"], found["product_id"]) == (pair["store_id"], pair["product_id"]):
                return found | {"taken_at": datetime.fromisoformat(section["taken_at"])}
        return None

    def _json(self, name):
        try:
            value = json.loads((self.directory / name).read_text())
        except (OSError, ValueError):
            return None
        return value if isinstance(value, dict) else None

    def _shards(self):
        records, expected = [], self.settings.get("workers", 1)
        shards = sorted(self.directory.glob("shard-*.jsonl"))
        if len(shards) != expected:
            self.gaps.append(f"{len(shards)} of {expected} generator shards")
        for shard in shards:
            found = []
            for number, line in enumerate(shard.read_text().splitlines(), 1):
                try:
                    found.append(json.loads(line))
                except ValueError:
                    self.gaps.append(f"{shard.name} line {number} is damaged")
            if not found or found[-1] != {"kind": "end", "records": len(found) - 1}:
                self.gaps.append(f"{shard.name} is cut off")
            records += found
        return records
