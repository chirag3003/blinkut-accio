"""Writes what one generator process observes to the stream that becomes its shard."""

import json


class Recorder:
    def __init__(self, stream):
        self.phase, self.stage = "setup", None
        self._file = stream
        self._written = 0

    def attempt(self, record):
        self.write({"phase": self.phase, "stage": self.stage} | record)

    def write(self, record):
        self._file.write(json.dumps(record, separators=(",", ":")) + "\n")
        self._written += 1

    def finish(self):
        """The end record proves that nothing is missing before it."""
        self._file.write(json.dumps({"kind": "end", "records": self._written}) + "\n")
        self._file.close()
