"""The three verdicts, and the checks that every scenario shares."""

from enum import IntEnum


class Verdict(IntEnum):  # Ordered: the worst check decides.
    PASSED = 0
    INCONCLUSIVE = 1
    FAILED = 2

    def __str__(self):
        return self.name.lower()


EXIT_CODES = {Verdict.PASSED: 0, Verdict.FAILED: 1, Verdict.INCONCLUSIVE: 3}


class Checks:
    """Every check is kept, those that hold too, so that none can go missing unseen."""

    def __init__(self):
        self.found = []

    def require(self, name, holds, detail="", otherwise=Verdict.FAILED):
        self.found.append((name, Verdict.PASSED if holds else otherwise, detail))
        return holds

    def confirm(self, name, holds, detail=""):
        """Like require, for evidence whose absence proves nothing either way."""
        return self.require(name, holds, detail, Verdict.INCONCLUSIVE)

    @property
    def verdict(self):
        return max((verdict for _, verdict, _ in self.found), default=Verdict.INCONCLUSIVE)


CLOCKS_APART_S = 0.5  # Beyond this, the merged interval and dispatch spread mislead.


def check_generator(checks, evidence):
    """The records are complete and every answer kept the contract."""
    checks.confirm("generator records complete", not evidence.gaps, "; ".join(evidence.gaps))
    faults = [r["error"] for r in evidence.of("fault")]
    exit_code = evidence.generator.get("exit_code")
    checks.confirm("generator ended cleanly", exit_code == 0 and not faults,
                   "; ".join([f"exit code {exit_code}", *faults[:3]]))
    windows = len(evidence.of("window"))
    checks.confirm("a measured window was recorded", evidence.window is not None,
                   "" if evidence.window else f"{windows} window records, without a positive length" if windows else "none")
    offsets = [w["clock_offset_s"] for w in evidence.of("worker")]
    apart = max(offsets, default=0) - min(offsets, default=0)
    checks.confirm("worker clocks agree", apart <= CLOCKS_APART_S,
                   f"they are {apart:.2f} s apart: synchronize the machines" if apart > CLOCKS_APART_S else "")
    broken = [f"{a['route']}: {a['reason']}" for a in evidence.of("attempt", ruling="broken")]
    checks.require("every answer keeps the contract", not broken,
                   f"{len(broken)} did not, such as {broken[0]}" if broken else "")


def check_barrier(checks, evidence):
    """All customers were ready before one of them started."""
    expected = evidence.settings.get("users")
    barriers = evidence.of("barrier")
    ready = sum(b["ready"] for b in barriers)
    checks.confirm("all customers started together", bool(barriers) and all(b["opened"] for b in barriers) and ready == expected,
                   f"{ready} of {expected} customers ready")
