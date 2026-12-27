"""What one answer means to a customer: the table of Flow 10 §10.2. No I/O."""

from dataclasses import dataclass, field
from enum import Enum

QUEUED = "WAITING_ROOM"
WAIT_CODES = {QUEUED, "RATE_LIMIT_EXCEEDED", "SERVICE_OVERLOADED"}


@dataclass(frozen=True)
class Answer:
    status: int  # 0 if no complete response arrived.
    headers: dict = field(default_factory=dict)  # Names in lower case.
    body: object = None  # Decoded JSON, or None.
    error: str | None = None  # Why no response arrived.

    @property
    def code(self):
        code = self.body.get("code") if isinstance(self.body, dict) else None
        return code if isinstance(code, str) else None

    @property
    def retry_after(self):
        """Whole seconds, at least 1, or None."""
        value = self.headers.get("retry-after", "")
        return int(value) if value.isascii() and value.isdigit() and int(value) >= 1 else None


class Action(Enum):
    ACCEPT = "accept"
    SHORTAGE = "shortage"
    CONFLICT = "conflict"
    WAIT = "wait"  # Definitely not done. Ask again after the given time.
    REPLAY = "replay"  # It may have been done. Only the same request can tell.
    BROKEN = "broken"  # The answer is not one the contract allows here.


@dataclass(frozen=True)
class Ruling:
    action: Action
    reason: str = ""
    wait: int = 0

    @property
    def expected(self):
        """A protocol outcome, which is not the same as a sale."""
        return self.action in (Action.ACCEPT, Action.SHORTAGE, Action.WAIT)


def judge(answer, check, may_run_out, success=200):
    """check returns what is wrong with a successful body, or None. A success
    other than 200 has no body."""
    status, code, wait = answer.status, answer.code, answer.retry_after
    if status == 0 or status >= 500:
        return Ruling(Action.REPLAY, answer.error or code or f"HTTP {status}", wait or 0)
    if status == success != 200:
        return Ruling(Action.ACCEPT)
    if status == success:
        problem = check(answer.body) if isinstance(answer.body, dict) else "not a JSON object"
        return Ruling(Action.BROKEN, f"malformed success: {problem}") if problem else Ruling(Action.ACCEPT)
    if status == 409 and code == "CHECKOUT_IN_PROGRESS":
        return Ruling(Action.WAIT, code, wait or 1)
    if status == 409 and code == "INSUFFICIENT_STOCK" and may_run_out:
        return Ruling(Action.SHORTAGE, code)
    if status == 409 and code:
        return Ruling(Action.CONFLICT, code)
    if status == 429 and code in WAIT_CODES and wait:
        return Ruling(Action.WAIT, code, wait)
    if status == 429:
        return Ruling(Action.BROKEN, f"429 {code} with Retry-After {answer.headers.get('retry-after')!r}")
    return Ruling(Action.BROKEN, f"unexpected HTTP {status} {code or ''}".rstrip())
